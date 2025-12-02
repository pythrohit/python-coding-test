from django.db import models
from django.utils import timezone
import uuid

# Create your models here.


class Job(models.Model):
    STATUS_CHOICES = [
        ("queued", "Queued"),
        ("in_progress", "In Progress"),
        ("finished", "Finished"),
        ("failed", "Failed"),
    ]
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    domain = models.CharField(max_length=255)
    status = models.CharField(max_length=32, choices=STATUS_CHOICES, default="queued")
    total_keywords = models.IntegerField(default=0)
    completed_keywords = models.IntegerField(default=0)
    created_at = models.DateTimeField(default=timezone.now)

    def __str__(self):
        return f"{self.id} - {self.domain}"

class JobKeyword(models.Model):
    STATUS_CHOICES = [
        ("queued", "Queued"),
        ("in_progress", "In Progress"),
        ("done", "Done"),
        ("failed", "Failed"),
        ("not_found", "Not Found"),
    ]
    job = models.ForeignKey(Job, related_name="keywords", on_delete=models.CASCADE)
    keyword = models.CharField(max_length=512)
    status = models.CharField(max_length=32, choices=STATUS_CHOICES, default="queued")
    serp_json = models.JSONField(null=True, blank=True)
    rank = models.IntegerField(null=True, blank=True)
    found_url = models.CharField(max_length=2000, null=True, blank=True)
    error = models.TextField(null=True, blank=True)
    created_at = models.DateTimeField(default=timezone.now)

    class Meta:
        unique_together = ("job", "keyword")

    def __str__(self):
        return f"{self.keyword} ({self.status})"
