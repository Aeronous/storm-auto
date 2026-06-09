# Storm Suit Azure Blob Downloader

Downloads completed root folders (Azure Blob prefixes) from the `project-storm-suit` container to an Ubuntu server.

A folder is considered complete only when it contains a `_READY` marker file. This prevents downloading partially uploaded data.

## Created behavior

- Runs periodically via `systemd timer`.
- Authenticates using an Azure Service Principal.
- Lists root prefixes with `_READY`.
- Skips prefixes already downloaded in local state.
- Calculates total prefix size before download.
- Requires free disk space = prefix size + 20 GB spare.
- Downloads into a temporary `.partial` directory first.
- Atomically moves completed downloads into the final destination.
- Writes clear logs to stdout/journald and to `/var/log/storm-suit-downloader.log`.

## Expected Blob layout

```text
project-storm-suit/
└── 6.7.26/
    ├── 001/vc1.mf4
    ├── 002/vc1.mf4
    └── _READY
```

The `_READY` file must be uploaded last.

## Install on Ubuntu

Run as root or with sudo.

```bash
sudo useradd --system --home /var/lib/storm-suit-downloader --create-home --shell /usr/sbin/nologin stormdl

sudo mkdir -p /opt/storm-suit-downloader /etc/storm-suit-downloader /var/lib/storm-suit-downloader /data/storm-suit
sudo cp storm_suit_downloader.py requirements.txt /opt/storm-suit-downloader/
sudo cp config.example.yaml /etc/storm-suit-downloader/config.yaml
sudo cp storm-suit-downloader.env.example /etc/storm-suit-downloader/storm-suit-downloader.env

sudo chown -R stormdl:stormdl /opt/storm-suit-downloader /var/lib/storm-suit-downloader /data/storm-suit
sudo chmod 750 /opt/storm-suit-downloader /var/lib/storm-suit-downloader /data/storm-suit
sudo chmod 640 /etc/storm-suit-downloader/config.yaml
sudo chmod 600 /etc/storm-suit-downloader/storm-suit-downloader.env

sudo apt-get update
sudo apt-get install -y python3-venv
sudo python3 -m venv /opt/storm-suit-downloader/venv
sudo /opt/storm-suit-downloader/venv/bin/pip install --upgrade pip
sudo /opt/storm-suit-downloader/venv/bin/pip install -r /opt/storm-suit-downloader/requirements.txt
```

Edit the environment file and set the rotated secret:

```bash
sudo nano /etc/storm-suit-downloader/storm-suit-downloader.env
```

Edit config if needed:

```bash
sudo nano /etc/storm-suit-downloader/config.yaml
```

Install systemd files:

```bash
sudo cp storm-suit-downloader.service /etc/systemd/system/
sudo cp storm-suit-downloader.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now storm-suit-downloader.timer
```

## Run manually once

```bash
sudo -u stormdl AZURE_CLIENT_SECRET='<secret>' \
  /opt/storm-suit-downloader/venv/bin/python \
  /opt/storm-suit-downloader/storm_suit_downloader.py \
  --config /etc/storm-suit-downloader/config.yaml
```

## Logs

```bash
sudo journalctl -u storm-suit-downloader.service -n 100 --no-pager
sudo tail -f /var/log/storm-suit-downloader.log
```

## Change polling interval

Edit `/etc/systemd/system/storm-suit-downloader.timer`:

```ini
OnUnitActiveSec=5min
```

Then:

```bash
sudo systemctl daemon-reload
sudo systemctl restart storm-suit-downloader.timer
```

## State file

Downloaded prefixes are recorded in:

```text
/var/lib/storm-suit-downloader/state.json
```

To force a re-download, remove a prefix from this file and delete the local destination folder.

## Security notes

- Do not store the client secret in source control.
- Rotate the Service Principal secret before sharing it externally.
- The Service Principal should have only `Storage Blob Data Reader` on the specific container.
- The script does not upload or delete anything in Azure.
