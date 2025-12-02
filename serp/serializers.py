from rest_framework import serializers
from .models import Job, JobKeyword

class JobKeywordSerializer(serializers.ModelSerializer):
    class Meta:
        model = JobKeyword
        fields = ['id','keyword','status','rank','found_url','serp_json','error']

class JobSerializer(serializers.ModelSerializer):
    keywords = JobKeywordSerializer(many=True, read_only=True)
    class Meta:
        model = Job
        fields = ['id','domain','status','total_keywords','completed_keywords','created_at','keywords']
