"""Provision an organization API client with the migration credential."""
import argparse
import hashlib
import os
import secrets
from uuid import UUID, uuid4

import psycopg


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("organization", type=UUID)
    organization = parser.parse_args().organization
    key = "ful_" + secrets.token_urlsafe(32)
    with psycopg.connect(os.environ["DATABASE_URL"]) as db:
        db.execute("""INSERT INTO fulfillment.principals (id, organization_id, role, key_hash)
                      VALUES (%s,%s,'api_client',%s)""",
                   (uuid4(), organization, hashlib.sha256(key.encode()).digest()))
    print(key)


if __name__ == "__main__":
    main()
