"""add received_at to anomalies

Revision ID: 940a3e403cd5
Revises: 3eb63e3b3b3c
Create Date: 2026-12-27 15:20:42.968479

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '940a3e403cd5'
down_revision: Union[str, Sequence[str], None] = '3eb63e3b3b3c'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.execute("alter table anomalies add column received_at timestamptz not null default now();")
    pass


def downgrade() -> None:
    """Downgrade schema."""
    op.execute("alter table anomalies drop column received_at;")
    pass
