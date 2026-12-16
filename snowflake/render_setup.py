"""Fill a client's two public keys into snowflake/setup.sql. Writes <secrets dir>/setup_rendered.sql (git-ignored).

  python snowflake/render_setup.py                 # Tallyline: secrets/recon_{loader,agent}_rsa_key.pub
  python snowflake/render_setup.py brightwell      # Brightwell: its own database, users and roles, and the
                                                   # keys in secrets/brightwell/ (Slice 11)

Generate the key pairs first (see README, Slice 5). Only public keys go into the SQL.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from recon.tenancy import FIRST_TENANT, load_tenants, snowflake_sql  # noqa: E402


def public_key_body(path: Path) -> str:
    """The base64 body of a PEM public key, on one line, as Snowflake's RSA_PUBLIC_KEY expects."""
    return "".join(line for line in path.read_text().splitlines() if "-----" not in line)


def main(tenant_id: str = FIRST_TENANT) -> None:
    tenant = load_tenants()[tenant_id]
    sql = snowflake_sql(tenant, (ROOT / "snowflake" / "setup.sql").read_text())
    secrets = ROOT / tenant.secrets_dir
    for user in ("loader", "agent"):
        key = public_key_body(secrets / f"recon_{user}_rsa_key.pub")
        sql = re.sub(rf"\{{\{{RECON(?:_[A-Z0-9]+)?_{user.upper()}_PUBLIC_KEY\}}\}}", key, sql)
    assert "{{" not in sql, "a placeholder was not filled"
    out = secrets / "setup_rendered.sql"
    out.write_text(sql)
    print(f"wrote {out}")


if __name__ == "__main__":
    main(*sys.argv[1:2])
