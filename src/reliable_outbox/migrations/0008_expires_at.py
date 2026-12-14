from django.db import migrations, models


class Migration(migrations.Migration):
    """A nullable column: metadata-only. Its index follows, CONCURRENTLY, in 0009."""

    dependencies = [("reliable_outbox", "0007_cancelled_status")]

    operations = [
        migrations.AddField(
            model_name="outboxmessage",
            name="expires_at",
            field=models.DateTimeField(
                blank=True, help_text="Never delivered after this time.", null=True
            ),
        ),
    ]
