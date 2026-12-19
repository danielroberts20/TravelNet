"""
config/settings.py
~~~~~~~~~~~~~~~~~~
Environment-sourced settings for TravelNet, validated at startup.

All values are read from the .env file (or real environment variables).
Everything else — paths, currencies, metrics, aggregation maps — lives in
config/general.py as plain Python constants.

Usage:
    from config.settings import settings

    settings.smtp_host
    settings.fx_api_key
    ...
"""

from pathlib import Path
from typing import Optional
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings


def lenient_float(value, default=None):
    """An optional numeric setting must never stop the API from starting: blank or unparseable gives `default`."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return default
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


class Settings(BaseSettings):

    # --- Auth tokens ---
    upload_token: str = Field(alias="UPLOAD_TOKEN")
    overland_token: str = Field(alias="OVERLAND_TOKEN")
    watchdog_token: str = Field(alias="WATCHDOG_TOKEN") 

    # --- SSH ---
    compute_host: str = Field(alias="COMPUTE_HOST")
    compute_port: int = Field(alias="COMPUTE_PORT")
    compute_username: str = Field(alias="COMPUTE_USERNAME")
    # Authentication to the compute host. Prefer a key (COMPUTE_SSH_KEY_PATH); the password is
    # kept only as a fallback while migrating and can be removed once the key works.
    compute_password: Optional[str] = Field(default=None, alias="COMPUTE_PASSWORD")
    compute_ssh_key_path: Optional[str] = Field(default=None, alias="COMPUTE_SSH_KEY_PATH")
    # known_hosts file (from `ssh-keyscan -p PORT HOST`). When set, unknown or changed host keys
    # are refused instead of silently trusted.
    compute_known_hosts_path: Optional[str] = Field(default=None, alias="COMPUTE_KNOWN_HOSTS_PATH")
    # Optional second route straight into Windows (its OpenSSH service), used to SHUT DOWN the PC when WSL's
    # sshd is not running. Enabled only when a key path is set. The key should be locked to the shutdown
    # command in Windows' authorized_keys. Host key goes in the same known_hosts file ([host]:port).
    compute_windows_key_path: Optional[str] = Field(default=None, alias="COMPUTE_WINDOWS_KEY_PATH")
    compute_windows_port: int = Field(default=22, alias="COMPUTE_WINDOWS_PORT")
    compute_windows_username: Optional[str] = Field(default=None, alias="COMPUTE_WINDOWS_USERNAME")
    # Minutes after a wake before TravelNet tells you the PC is still not reachable over SSH.
    compute_wake_alert_minutes: int = Field(default=5, alias="COMPUTE_WAKE_ALERT_MINUTES")
    # Narrow token for the PC itself (its boot script, power guard and jobs): accepted only on /compute/* and
    # /metadata/display/pc, never on uploads or data routes. Unset = the PC must still use the upload token.
    compute_api_token: Optional[str] = Field(default=None, alias="COMPUTE_API_TOKEN")
    # Narrow tokens for the phone (plan: docs plans/NARROW_TOKENS.md). PHONE_TOKEN is the iOS Shortcuts' token (Data Jar);
    # HEALTH_TOKEN is Health Auto Export's (its three health upload routes only). Unset = only the owner token works there.
    phone_token: Optional[str] = Field(default=None, alias="PHONE_TOKEN")
    health_token: Optional[str] = Field(default=None, alias="HEALTH_TOKEN")

    @field_validator("compute_api_token", "phone_token", "health_token", mode="before")
    @classmethod
    def _compute_token_blank_is_unset(cls, v):
        return v if isinstance(v, str) and v.strip() else None

    # --- Notification webhooks ---
    custom_notification_time_sensitive: str = Field(alias="CUSTOM_NOTIFICATION_TIME_SENSITIVE")
    custom_notification_not_time_sensitive: str = Field(alias="CUSTOM_NOTIFICATION_NOT_TIME_SENSITIVE")
    warning_notification: str = Field(alias="WARNING_NOTIFICATION")
    error_notification: str = Field(alias="ERROR_NOTIFICATION")
    journal_notification: str = Field(alias="JOURNAL_NOTIFICATION")
    retro_notification: str = Field(alias="RETRO_JOURNAL_NOTIFICATION")
    label_known_place_notification: str = Field(alias="LABEL_KNOWN_PLACE_NOTIFICATION")
    # Pushcut notification whose action runs a Shortcut that starts HAE's MCP server on the phone.
    health_gap_notification: Optional[str] = Field(default=None, alias="HEALTH_GAP_NOTIFICATION")

    # --- Healthchecks.io dead-man's switch (pinged every 5 min from the check_watchdog flow); empty = off ---
    travelnet_healthcheck_io_ping_url: Optional[str] = Field(default=None, alias="TRAVELNET_HEALTHCHECK_IO_PING_URL")

    # --- Health Auto Export MCP server (phone, reached over Tailscale) ---
    hae_host: Optional[str] = Field(default=None, alias="HAE_HOST")
    hae_port: int = Field(default=9000, alias="HAE_PORT")
    hae_token: Optional[str] = Field(default=None, alias="HAE_TOKEN")

    # --- External APIs ---
    fx_api_key: str = Field(alias="FX_API_KEY")

    # --- Wake On LAN ---
    wol_host: str = Field(alias="WOL_HOST")
    wol_api_key: str = Field(alias="WOL_API_KEY")

    # --- GitHub ---
    github_public_stats_token: str = Field(alias="GITHUB_PUBLIC_STATS_TOKEN")
    github_repo: str = Field(alias="GITHUB_REPO")
    # sync-automation-docs (live mode only): the private docs repository and a fine-grained token limited to it
    # (Contents and Pull requests, read and write). Unset = live mode refuses to run; shadow mode needs neither.
    docs_repo: Optional[str] = Field(default=None, alias="DOCS_REPO")
    docs_repo_token: Optional[str] = Field(default=None, alias="DOCS_REPO_TOKEN")

    # --- Power Consumption ---
    shelly_ip: str = Field(alias="SHELLY_IP")
    watchdog_maintenance_url: str = Field(alias="WATCHDOG_MAINTENANCE_URL")
    # Bearer token for the Watchdog's control routes (its WATCHDOG_ADMIN_TOKEN); the shutdown ping needs it.
    # Separate from UPLOAD_TOKEN: only the Dashboard sends it, to the destructive table-reset route. Unset = route disabled.
    admin_token: Optional[str] = Field(default=None, alias="ADMIN_TOKEN")
    # Key for the stable per-area offset in /public/location. Unset = derived from UPLOAD_TOKEN. "hex:<64 hex digits>" is
    # read as raw key bytes, so the derived key can be pinned here before the upload token is rotated
    # (scripts/token_setup.py pin-public-location-key).
    public_location_key: Optional[str] = Field(default=None, alias="PUBLIC_LOCATION_KEY")
    watchdog_admin_token: Optional[str] = Field(default=None, alias="WATCHDOG_ADMIN_TOKEN")

    # --- SMTP / email alerts ---
    smtp_host: str = Field(alias="ALERT_SMTP_HOST")
    smtp_port: int = Field(alias="ALERT_SMTP_PORT")          # coerced to int automatically
    smtp_username: str = Field(alias="ALERT_SMTP_USERNAME")
    email_sender: str = Field(alias="ALERT_EMAIL_SENDER")
    email_password: str = Field(alias="ALERT_EMAIL_PASSWORD")
    email_recipient: str = Field(alias="ALERT_EMAIL_RECIPIENT")

    # --- LLM / OpenAI ---
    openai_api_key: str = Field(alias="OPENAI_API_KEY")
    openai_model: str = Field(alias="OPENAI_MODEL")
    # Credit estimate on the Dashboard and the daily low-credit push (openai_budget.py). All optional: unset = off.
    # The Admin key is separate from OPENAI_API_KEY, can read organisation costs only if given that permission, and
    # must never be logged. SINCE/START are a calibration pair: the credit balance shown on the OpenAI billing page
    # on that date, and that date (YYYY-MM-DD, UTC); spend from that date on is subtracted from it.
    openai_admin_key: Optional[str] = Field(default=None, alias="OPENAI_ADMIN_KEY")
    openai_credit_start: Optional[float] = Field(default=None, alias="OPENAI_CREDIT_START")
    openai_credit_since: Optional[str] = Field(default=None, alias="OPENAI_CREDIT_SINCE")
    openai_credit_low: float = Field(default=2.0, alias="OPENAI_CREDIT_LOW")

    @field_validator("openai_credit_start", mode="before")
    @classmethod
    def _credit_start_lenient(cls, v):
        return lenient_float(v)

    @field_validator("openai_credit_low", mode="before")
    @classmethod
    def _credit_low_lenient(cls, v):
        return lenient_float(v, 2.0)

    # --- Bank APIs (banking/) ---
    # All optional: a provider whose key is unset is simply skipped by the sync flow. Keys are read-only access to the
    # owner's own accounts and must never be logged. A blank value (NAME=) counts as unset.
    endute_api_key: Optional[str] = Field(default=None, alias="ENDUTE_API_KEY")
    # Akahu personal app (NZ): both tokens come from my.akahu.nz/developers; the provider is on only when both are set.
    akahu_app_token: Optional[str] = Field(default=None, alias="AKAHU_APP_TOKEN")
    akahu_user_token: Optional[str] = Field(default=None, alias="AKAHU_USER_TOKEN")
    # Up (AU) personal access token, from the Up app (Data sharing)
    up_api_token: Optional[str] = Field(default=None, alias="UP_API_TOKEN")
    # Endute webhook signing secret (whsec_...). Unset = the /v1/webhooks/endute route answers 404 (off).
    endute_webhook_secret: Optional[str] = Field(default=None, alias="ENDUTE_WEBHOOK_SECRET")

    @field_validator("endute_api_key", "akahu_app_token", "akahu_user_token", "up_api_token", "endute_webhook_secret", mode="before")
    @classmethod
    def _blank_key_is_unset(cls, v):
        return v.strip() or None if isinstance(v, str) else v

    # --- Rclone / R2 ---
    age_key_path: str = Field(alias="AGE_KEY_PATH")
    rclone_remote: str = Field(alias="RCLONE_REMOTE")
    rclone_bucket: str = Field(alias="RCLONE_BUCKET")

    # --- Trevor ---
    trevor_url: str = Field(alias="TREVOR_URL", default="http://trevor:8300")
    trevor_api_key: str = Field(alias="TREVOR_API_KEY")

    pico_ip: str = Field(alias="PICO_IP")
    pico_udp_port: int = Field(alias="PICO_UDP_PORT")

    model_config = {
        "env_file": Path(__file__).parent.parent.parent / ".env",  # → server/.env
        "populate_by_name": True,
        "extra": "ignore",  # silently drop any .env vars not declared in this model
    }

    @property
    def smtp_config(self) -> dict:
        """Ready-to-unpack dict for send_email() and CronJobMailer."""
        return {
            "smtp_host": self.smtp_host,
            "smtp_port": self.smtp_port,
            "username": self.smtp_username,
            "sender": self.email_sender,
            "password": self.email_password,
            "recipient": self.email_recipient,
        }



settings = Settings()