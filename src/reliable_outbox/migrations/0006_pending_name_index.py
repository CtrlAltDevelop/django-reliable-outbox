from django.contrib.postgres.operations import AddIndexConcurrently
from django.db import migrations, models


class Migration(migrations.Migration):
    """Index for workers that filter on the message name. Non-atomic: CONCURRENTLY."""

    atomic = False

    dependencies = [("reliable_outbox", "0005_priority_and_unique_indexes")]

    operations = [
        AddIndexConcurrently(
            model_name="outboxmessage",
            index=models.Index(
                condition=models.Q(("status", "pending")),
                fields=["name", "-priority", "id"],
                name="outbox_pending_name_idx",
            ),
        ),
    ]
