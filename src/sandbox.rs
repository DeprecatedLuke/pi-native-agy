use anyhow::{Context, Result};
use std::{
    collections::HashMap,
    fs::File,
    path::{Path, PathBuf},
};
use tokio::process::Command;

pub const CWD: &str = "/work";
pub const BRIDGE: &str = "/app/pi-native-agy";

pub enum Launcher {
    Direct(PathBuf),
    #[cfg(target_os = "linux")]
    Bubblewrap {
        bwrap: PathBuf,
        agy: PathBuf,
    },
}

impl Launcher {
    pub fn new(agy: PathBuf, direct: bool, path: Option<&str>) -> Result<Self> {
        if direct {
            let binary = if agy.is_relative() && agy.components().count() > 1 {
                agy.canonicalize()?
            } else {
                agy
            };
            return Ok(Self::Direct(binary));
        }
        #[cfg(not(target_os = "linux"))]
        anyhow::bail!(
            "agy runs in bubblewrap, which requires Linux; set PI_NATIVE_AGY_UNSAFE=1 to run it without a sandbox"
        );
        #[cfg(target_os = "linux")]
        Ok(Self::Bubblewrap {
            bwrap: linux::executable(Path::new("bwrap"), path)
                .context("agy runs in bubblewrap, but bwrap is not on PATH; install bubblewrap, or set PI_NATIVE_AGY_UNSAFE=1 to run agy without a sandbox")?,
            agy: linux::executable(&agy, path)
                .context("Cannot locate agy; install it or set PI_NATIVE_AGY_BIN")?,
        })
    }

    pub fn sandboxed(&self) -> bool {
        !matches!(self, Self::Direct(_))
    }

    pub fn command(
        &self,
        dir: Option<&Path>,
        profile: Option<&Path>,
        helper: Option<&Path>,
        env: &HashMap<String, String>,
    ) -> Result<Command> {
        match self {
            Self::Direct(agy) => {
                let _ = (profile, helper);
                // Inherit only the environment selected by the plugin.
                let mut cmd = Command::new(agy);
                cmd.env_clear()
                    .envs(env)
                    .env("AGY_CLI_DISABLE_AUTO_UPDATE", "1");
                if let Some(dir) = dir {
                    cmd.current_dir(dir);
                } else if let Some(home) = env.get("HOME").map(Path::new).filter(|p| p.is_dir()) {
                    cmd.current_dir(home);
                }
                Ok(cmd)
            }
            #[cfg(target_os = "linux")]
            Self::Bubblewrap { bwrap, agy } => {
                linux::command(bwrap, agy, dir, profile, helper, env)
                    .context("Cannot prepare the agy bwrap sandbox")
            }
        }
    }
}

pub fn open_profile_file(root: &Path, path: &Path, sandboxed: bool) -> Option<File> {
    if !sandboxed {
        return File::open(root.join(path)).ok();
    }
    // The worker can modify its own mounted directories. Never follow a symlink it
    // placed there out into the host filesystem or block on a FIFO.
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{Mode, OFlags, ResolveFlags, openat2};
        let fd = openat2(
            File::open(root).ok()?,
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        )
        .ok()?;
        let file = File::from(fd);
        file.metadata().ok()?.is_file().then_some(file)
    }
    #[cfg(not(target_os = "linux"))]
    None
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use anyhow::ensure;
    use rustix::{
        fs::{Access, Mode, OFlags, access, open},
        io::{Errno, FdFlags, fcntl_setfd},
        thread::{CapabilitySet, CapabilitySets, set_capabilities, set_no_new_privs},
    };
    use std::{env, fs, io::ErrorKind, os::fd::AsRawFd};

    pub fn executable(name: &Path, path: Option<&str>) -> Option<PathBuf> {
        let usable = |p: &Path| p.is_file() && access(p, Access::EXEC_OK).is_ok();
        if name.is_absolute() || name.components().count() > 1 {
            return name.canonicalize().ok().filter(|p| usable(p));
        }
        env::split_paths(path?)
            .map(|dir| dir.join(name))
            .find(|p| usable(p))?
            .canonicalize()
            .ok()
    }

    pub fn command(
        bwrap: &Path,
        agy: &Path,
        dir: Option<&Path>,
        profile: Option<&Path>,
        helper: Option<&Path>,
        env: &HashMap<String, String>,
    ) -> Result<Command> {
        let mut cmd = Command::new(bwrap);
        cmd.env_clear()
            .env("HOME", "/home/agy")
            .env("PATH", "/app:/usr/bin:/bin")
            .env("TMPDIR", "/tmp")
            .env("LANG", "C.UTF-8")
            .env("SSH_TTY", "pi-native-agy") // agy file storage, not the desktop keyring
            .env("AGY_CLI_DISABLE_AUTO_UPDATE", "1")
            .current_dir(dir.unwrap_or_else(|| Path::new("/")));
        for key in [
            "HTTPS_PROXY",
            "HTTP_PROXY",
            "NO_PROXY",
            "https_proxy",
            "http_proxy",
            "no_proxy",
        ] {
            if let Some(value) = env.get(key) {
                cmd.env(key, value);
            }
        }
        cmd.args([
            "--unshare-all",
            "--unshare-user",
            "--disable-userns",
            "--share-net",
        ])
        .args(["--cap-drop", "ALL", "--die-with-parent", "--new-session"])
        .args(["--dev", "/dev", "--proc", "/proc", "--tmpfs", "/tmp"])
        .args(["--tmpfs", "/home/agy", "--tmpfs", CWD, "--chdir", CWD]);
        // Start from an empty root. In particular, no host /, /home, /run,
        // /tmp, project, or directory containing either executable is mounted.
        for path in [
            "/lib",
            "/lib64",
            "/usr/lib",
            "/usr/lib64",
            "/bin/sh",
            "/usr/bin/env",
        ] {
            cmd.args(["--ro-bind-try", path, path]);
        }
        cmd.arg("--ro-bind").arg(agy).arg("/app/agy");

        // Pass open files, not contents or secrets in argv. Copies also work
        // for resolver files mounted from deleted inodes in an outer sandbox.
        let mut files = Vec::new();
        let mut copy = |cmd: &mut Command, file: File, mode: &str, dst: &str| {
            cmd.args(["--perms", mode, "--file"])
                .arg(file.as_raw_fd().to_string())
                .arg(dst);
            files.push(file);
        };
        for path in [
            "/etc/ld.so.cache",
            "/etc/resolv.conf",
            "/etc/hosts",
            "/etc/nsswitch.conf",
            "/etc/localtime",
            "/etc/ssl/certs/ca-certificates.crt",
            "/etc/ssl/cert.pem",
            "/etc/pki/tls/certs/ca-bundle.crt",
            "/etc/ssl/ca-bundle.pem",
        ] {
            match File::open(path) {
                Ok(file) => copy(&mut cmd, file, "0444", path),
                Err(e) if e.kind() == ErrorKind::NotFound => (),
                Err(e) => return Err(e).with_context(|| format!("Cannot open {path}")),
            }
        }
        // Let the CLI refresh its private copy without mounting the host
        // profile or writing anything back to the original login.
        if let Some(profile) = profile {
            let token = profile.join("antigravity-cli/antigravity-oauth-token");
            let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOFOLLOW;
            match open(&token, flags, Mode::empty()) {
                Ok(fd) => {
                    let file = File::from(fd);
                    ensure!(
                        file.metadata()?.is_file(),
                        "Expected a regular agy login file"
                    );
                    copy(
                        &mut cmd,
                        file,
                        "0600",
                        "/home/agy/.gemini/antigravity-cli/antigravity-oauth-token",
                    );
                }
                Err(Errno::NOENT) => (),
                Err(e) => return Err(e).context("Cannot open the agy file login for the sandbox"),
            }
        }
        if let Some(helper) = helper {
            let dir = dir.context("Missing sandbox scratch directory")?;
            // Copy only the stdio helper into the worker, never Bun or the addon.
            copy(&mut cmd, File::open(helper)?, "0555", BRIDGE);
            cmd.arg("--ro-bind")
                .arg(dir.join(".agents"))
                .arg(Path::new(CWD).join(".agents"));
            cmd.arg("--ro-bind")
                .arg(dir.join("client.sock"))
                .arg(Path::new(CWD).join("client.sock"));
            for name in ["brain", "conversations"] {
                let scratch = dir.join("antigravity-cli").join(name);
                fs::create_dir_all(&scratch)?;
                cmd.arg("--bind")
                    .arg(scratch)
                    .arg(Path::new("/home/agy/.gemini/antigravity-cli").join(name));
            }
        }
        cmd.args(["--remount-ro", "/", "--", "/app/agy"]);

        // After fork, use only allocation-free system calls. Clear
        // CLOEXEC in this child alone, not in concurrent ACP workers. A
        // nested bwrap also refuses capabilities inherited from the outer host.
        unsafe {
            cmd.pre_exec(move || {
                set_no_new_privs(true)?;
                let empty = CapabilitySet::empty();
                set_capabilities(
                    None,
                    CapabilitySets {
                        effective: empty,
                        permitted: empty,
                        inheritable: empty,
                    },
                )?;
                for file in &files {
                    fcntl_setfd(file, FdFlags::empty())?;
                }
                Ok(())
            });
        }
        Ok(cmd)
    }
}
