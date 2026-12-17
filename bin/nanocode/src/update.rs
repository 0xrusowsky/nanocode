use std::time::Duration;

use nanocode_sync::mpsc::UnboundedSender;
use nanocode_tui::transcript::NoticeLevel;
use serde::Deserialize;

use crate::{app::AppEvent, host::Result};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const VERSION: &str = env!("CARGO_PKG_VERSION");
#[cfg(unix)]
const INSTALLER: &str = "install.sh";
#[cfg(windows)]
const INSTALLER: &str = "install.ps1";

#[derive(Deserialize)]
struct Release {
    tag_name: String,
    html_url: String,
    assets: Vec<ReleaseAsset>,
}

#[derive(Deserialize)]
struct ReleaseAsset {
    name: String,
    browser_download_url: String,
}

struct Update {
    version: String,
    changelog: String,
    installer: String,
}

pub fn notify(tx: UnboundedSender<AppEvent>) {
    if std::env::var_os("NANOCODE_SKIP_VERSION_CHECK").is_some() {
        return;
    }
    nanocode_platform::spawn_task(async move {
        if let Ok(Ok(Some(update))) = nanocode_platform::timeout(REQUEST_TIMEOUT, newer()).await {
            #[cfg(unix)]
            let run = "nanocode update";
            #[cfg(windows)]
            let run = &format!("irm {} | iex", update.installer);
            drop(tx.send(AppEvent::Notice(
                NoticeLevel::Warning,
                format!(
                    "nanocode {} is available (this is {VERSION}): run {run}. Changelog: {}",
                    update.version, update.changelog
                ),
            )));
        }
    });
}

#[cfg(unix)]
pub async fn update() -> Result<()> {
    let Some(update) = nanocode_platform::timeout(REQUEST_TIMEOUT, newer()).await?? else {
        println!("no published nanocode release is newer than {VERSION}");
        return Ok(());
    };
    let script = nanocode_platform::timeout(REQUEST_TIMEOUT, async {
        client()?
            .get(&update.installer)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await
    })
    .await??;
    let mut bin = std::env::current_exe()?.canonicalize()?;
    bin.pop();
    let mut command = std::process::Command::new("sh");
    command
        .arg("-c")
        .arg(script)
        .env("NANOCODE_NO_MODIFY_PATH", "1");
    if std::env::var_os("NANOCODE_BIN").is_none() {
        command.env("NANOCODE_BIN", bin);
    }
    eprintln!("nanocode: updating {VERSION} to {}", update.version);
    let status = nanocode_platform::spawn_blocking(move || command.status()).await??;
    if status.success() {
        Ok(())
    } else {
        Err(format!(
            "the {VERSION} to {} installer exited with {status}",
            update.version
        )
        .into())
    }
}

fn client() -> nanocode_http::Result<nanocode_http::Client> {
    nanocode_http::Client::builder()
        .user_agent(concat!("nanocode/", env!("CARGO_PKG_VERSION")))
        .build()
}

async fn newer() -> Result<Option<Update>> {
    let release: Release = client()?
        .get("https://api.github.com/repos/nanocodexyz/nanocode/releases/latest")
        .header(nanocode_http::header::ACCEPT, "application/vnd.github+json")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let version = release
        .tag_name
        .strip_prefix('v')
        .unwrap_or(&release.tag_name);
    if !matches!(
        (numbers(version), numbers(VERSION)),
        (Some(latest), Some(current)) if latest > current
    ) {
        return Ok(None);
    }
    Ok(release
        .assets
        .into_iter()
        .find(|asset| asset.name == INSTALLER)
        .map(|asset| Update {
            version: version.to_owned(),
            changelog: release.html_url,
            installer: asset.browser_download_url,
        }))
}

fn numbers(version: &str) -> Option<[u64; 3]> {
    let mut parts = version.split('.').map(str::parse);
    let numbers = [
        parts.next()?.ok()?,
        parts.next()?.ok()?,
        parts.next()?.ok()?,
    ];
    parts.next().is_none().then_some(numbers)
}
