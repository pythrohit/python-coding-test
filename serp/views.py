from django.http import StreamingHttpResponse, Http404
from rest_framework.decorators import api_view
from rest_framework.response import Response
from rest_framework import status
from .models import Job, JobKeyword
from .serializers import JobSerializer
from .tasks import process_job_task

# Create your views here.


@api_view(['POST'])
def create_job(request):
    data = request.data
    domain = data.get("domain")
    keywords = data.get("keywords")
    if not domain or not keywords:
        return Response({"detail":"domain and keywords required"}, status=status.HTTP_400_BAD_REQUEST)

    if isinstance(keywords, str):
        kw_list = [k.strip() for k in (keywords.replace(',', '\n').splitlines()) if k.strip()]
    elif isinstance(keywords, list):
        kw_list = [k.strip() for k in keywords if k.strip()]
    else:
        kw_list = []

    if not kw_list:
        return Response({"detail":"no keywords provided"}, status=status.HTTP_400_BAD_REQUEST)

    if len(kw_list) > 20:
        return Response({"detail":"max 20 keywords allowed"}, status=status.HTTP_400_BAD_REQUEST)
    
    job = Job.objects.create(domain=domain, total_keywords=len(kw_list))
    for kw in kw_list:
        JobKeyword.objects.create(job=job, keyword=kw)

    process_job_task.delay(str(job.id))
    serializer = JobSerializer(job)
    return Response(serializer.data, status=status.HTTP_201_CREATED)

@api_view(['GET'])
def get_job(request, job_id):
    try:
        job = Job.objects.get(pk=job_id)
    except Job.DoesNotExist:
        return Response({'detail':'not found'}, status=status.HTTP_404_NOT_FOUND)
    serializer = JobSerializer(job)
    return Response(serializer.data)

def stream_csv_response(job):
    """
    Generate CSV with columns:
    - keyword: The search keyword
    - status: done/failed/not_found
    - domain_rank: Position (1-10) where domain appears, or empty if not found
    - domain_found_url: The exact URL from the domain if found
    - top_10_results: JSON array of top 10 SERP results (title, url, position)
    """
    import json
    import csv
    import io
    
    # CSV header
    header = ['keyword', 'status', 'domain_rank', 'domain_found_url', 'top_10_results']
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(header)
    yield output.getvalue()
    output.seek(0)
    output.truncate(0)
    
    for k in job.keywords.all():
        # Extract top 10 SERP results from serp_json
        top_10_results = []
        if k.serp_json:
            try:
                tasks_list = k.serp_json.get("tasks") or []
                if tasks_list and isinstance(tasks_list, list):
                    first_task = tasks_list[0]
                    results = first_task.get("result") or []
                    items = []
                    if results and isinstance(results, list):
                        for r in results:
                            if isinstance(r, dict):
                                curr_items = r.get("items") or []
                                if curr_items:
                                    items.extend(curr_items)
                    if not items:
                        items = first_task.get("items") or []
                    
                    # Filter organic results and take top 10
                    organic_items = [
                        it for it in items 
                        if isinstance(it, dict) and (it.get("type") == "organic" or it.get("type_name") == "organic")
                    ]
                    if not organic_items:
                        organic_items = items
                    
                    # Extract top 10 results
                    for idx, entry in enumerate(organic_items[:10], start=1):
                        result_data = {
                            "position": idx,
                            "title": entry.get("title") or entry.get("text") or "",
                            "url": entry.get("url") or entry.get("link") or entry.get("item_url") or entry.get("displayed_url") or "",
                        }
                        top_10_results.append(result_data)
            except Exception:
                pass  # If parsing fails, top_10_results remains empty
        
        # Build row - escape special characters properly
        top_10_json = json.dumps(top_10_results) if top_10_results else ''
        row = [
            k.keyword,
            k.status,
            str(k.rank) if k.rank is not None else '',
            k.found_url or '',
            top_10_json
        ]
        writer.writerow(row)
        yield output.getvalue()
        output.seek(0)
        output.truncate(0)

@api_view(['GET'])
def download_csv(request, job_id):
    try:
        job = Job.objects.get(pk=job_id)
    except Job.DoesNotExist:
        raise Http404
    filename = f"serp_job_{job.id}.csv"
    response = StreamingHttpResponse(streaming_content=stream_csv_response(job), content_type='text/csv')
    response['Content-Disposition'] = f'attachment; filename="{filename}"'
    return response
