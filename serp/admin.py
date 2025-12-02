from django.contrib import admin
from .models import Job, JobKeyword

# Register your models here.


@admin.register(Job)
class JobAdmin(admin.ModelAdmin):
    list_display = ('id','domain','status','total_keywords','completed_keywords','created_at')

@admin.register(JobKeyword)
class JobKeywordAdmin(admin.ModelAdmin):
    list_display = ('id','job','keyword','status','rank')
