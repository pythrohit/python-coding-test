from django.urls import path
from . import views

urlpatterns = [
    path('jobs/', views.create_job, name='create_job'),
    path('jobs/<uuid:job_id>/', views.get_job, name='get_job'),
    path('jobs/<uuid:job_id>/download_csv/', views.download_csv, name='download_csv'),
]
