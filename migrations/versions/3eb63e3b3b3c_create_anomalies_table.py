"""create anomalies table

Revision ID: 3eb63e3b3b3c
Revises: 
Create Date: 2026-12-27 14:35:27.928177

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '3eb63e3b3b3c'
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.execute("""
        create table anomalies (
            id                  bigint generated always as identity primary key,
            timestamp           timestamptz not null,
            service             text not null,
            level               smallint not null default 0,
            trace_id            text not null,
            original_message    text not null,
            anomaly_score       real not null,
            metadata            jsonb not null default '{}'::jsonb,
            CONSTRAINT chk_anomalies_lvl CHECK (level between 0 and 5)
        );

        create index idx_anomalies_timestamp on anomalies (timestamp desc);
        create index idx_anomalies_service_level on anomalies (service, level);
        create index idx_anomalies_trace_id on anomalies (trace_id);
    """)
    pass


def downgrade() -> None:
    """Downgrade schema."""
    op.execute("""
        drop table if exists anomalies;
    """)
    pass
