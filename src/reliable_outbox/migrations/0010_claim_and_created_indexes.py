from django.contrib.postgres.operations import AddIndexConcurrently, RemoveIndexConcurrently
from django.db import migrations, models


class Migration(migrations.Migration):
    """Non-atomic: CONCURRENTLY, so publishing and claiming continue while they build."""

    atomic = False

    dependencies = [("reliable_outbox", "0009_expiry_index")]

    operations = [
        # New claim index first, then drop the old one, so claims are never unindexed.
        AddIndexConcurrently(
            model_name="outboxmessage",
            index=models.Index(
                condition=models.Q(("status", "pending")),
                fields=["-priority", "id", "run_at"],
                name="outbox_pending_claim_idx",
            ),
        ),
        RemoveIndexConcurrently(model_name="outboxmessage", name="outbox_pending_prio_idx"),
        AddIndexConcurrently(
            model_name="outboxmessage",
            index=models.Index(fields=["created_at"], name="outbox_created_idx"),
        ),
    ]
