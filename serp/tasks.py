# serp/tasks.py
import os
import asyncio
import logging
import httpx
from celery import shared_task
from asgiref.sync import async_to_sync, sync_to_async
from channels.layers import get_channel_layer

from .models import Job, JobKeyword

logger = logging.getLogger(__name__)

# DataForSEO credentials 
DFS_LOGIN = os.getenv("DFS_LOGIN")
DFS_PASSWORD = os.getenv("DFS_PASSWORD")


async def fetch_serp_for_keywords(keywords, concurrency=5, timeout_seconds=60, poll_interval=1.0):
    """
    keywords: list of dicts: [{'id': <str_or_uuid>, 'keyword': 'text'}, ...]
    Returns: list of dicts with results appended:
      {'id': ..., 'keyword': ..., 'ok': True/False, 'serp': {...} or None,
       'error': '...' or None}
    Behavior:
      - For each keyword, create a DataForSEO task via task_post
      - Poll task_get until results are ready or timeout
      - Return the full task_get JSON in 'serp' for downstream processing
    """
    semaphore = asyncio.Semaphore(concurrency)

    async def fetch_one(item):
        async with semaphore:
            result = {"id": item["id"], "keyword": item["keyword"], "ok": False, "serp": None, "error": None}
            if not (DFS_LOGIN and DFS_PASSWORD):
                result["error"] = "DFS_LOGIN/DFS_PASSWORD not set"
                return result

            # DataForSEO SERP v3:
            # - create tasks via task_post (POST with JSON array)
            # - fetch results via task_get/advanced/{id}
            post_url = "https://api.dataforseo.com/v3/serp/google/organic/task_post"
            get_base = "https://api.dataforseo.com/v3/serp/google/organic/task_get/advanced"

            timeout = httpx.Timeout(timeout_seconds + 10.0)
            try:
                async with httpx.AsyncClient(timeout=timeout, auth=(DFS_LOGIN, DFS_PASSWORD)) as client:
                    # 1) POST task
                    payload = [
                        {
                            "language_name": "English",
                            "location_name": "United States",
                            "keyword": item["keyword"]
                        }
                    ]
                    post_resp = await client.post(post_url, json=payload)
                    post_resp.raise_for_status()
                    post_json = post_resp.json()

                    # Extract task_id - defensive parsing
                    task_id = None
                    try:
                        tasks = post_json.get("tasks") or []
                        if tasks and isinstance(tasks, list) and len(tasks) > 0:
                            task_id = tasks[0].get("id") or tasks[0].get("task_id")
                    except Exception:
                        task_id = None

                    if not task_id:
                        result["error"] = f"task_post did not return task id: {post_json}"
                        logger.error("DataForSEO task_post failed for keyword %s: %s", item["keyword"], post_json)
                        return result

                    # 2) Poll task_get until status indicates ready or timeout
                    elapsed = 0.0
                    while elapsed < timeout_seconds:
                        get_url = f"{get_base}/{task_id}"
                        get_resp = await client.get(get_url)
                        
                        # Handle 404 - task not ready yet
                        if get_resp.status_code == 404:
                            await asyncio.sleep(poll_interval)
                            elapsed += poll_interval
                            continue
                        
                        try:
                            get_resp.raise_for_status()
                        except Exception as exc:
                            logger.warning("DataForSEO task_get error for task %s: %s", task_id, exc)
                            await asyncio.sleep(poll_interval)
                            elapsed += poll_interval
                            continue

                        get_json = get_resp.json()
                        tasks_list = get_json.get("tasks") or []
                       
                        if tasks_list and len(tasks_list) > 0:
                            first_task = tasks_list[0]
                            
                            # Check status_code first 
                            status_code = first_task.get("status_code")
                            status = first_task.get("status") or first_task.get("task_status") or ""
                            
                            if status_code == 20000:
                                # Success - result is ready
                                result["serp"] = get_json
                                result["ok"] = True
                                return result
                            
                            # Also check status string
                            status_lower = str(status).lower()
                            if status_lower in ("ready", "done", "completed", "success"):
                                result["serp"] = get_json
                                result["ok"] = True
                                return result
                            
                            # Check for failure
                            if status_lower in ("failed", "error") or (status_code and status_code >= 40000):
                                result["error"] = f"task status: {status} (code: {status_code})"
                                result["serp"] = get_json
                                logger.error("DataForSEO task failed for keyword %s: status=%s, code=%s", item["keyword"], status, status_code)
                                return result

                        # Not ready yet, wait and retry
                        await asyncio.sleep(poll_interval)
                        elapsed += poll_interval

                    # timeout reached
                    result["error"] = f"timeout waiting for task {task_id} (waited {timeout_seconds}s)"
                    logger.error("DataForSEO timeout for keyword %s, task_id: %s", item["keyword"], task_id)
                    return result

            except Exception as e:
                result["error"] = str(e)
                logger.exception("Exception fetching SERP for keyword %s: %s", item["keyword"], e)
                return result

    # Create tasks for all keywords
    tasks = [fetch_one(it) for it in keywords]
    
    # Use as_completed to process results as they finish (for real-time updates)
    results = []
    for coro in asyncio.as_completed(tasks):
        result = await coro
        results.append(result)
    
    return results


# ---- Celery task ----
@shared_task(bind=True)
def process_job_task(self, job_id):
    """
    Synchronous Celery task that:
    1. Loads Job and JobKeywords from DB (sync)
    2. Marks job in_progress and notifies websocket clients (sync)
    3. Calls async fetcher (asyncio.run) to get SERP JSONs
    4. Updates each JobKeyword in DB (sync) and sends per-keyword progress
    5. Marks job finished/failed and notifies clients
    """
    channel_layer = get_channel_layer()

    try:
        job = Job.objects.get(pk=job_id)
    except Job.DoesNotExist:
        logger.warning("Job %s does not exist", job_id)
        return

    # mark job in_progress
    job.status = "in_progress"
    job.save()

    # initial broadcast
    async_to_sync(channel_layer.group_send)(
        f"job_{job_id}",
        {
            "type": "job.progress",
            "payload": {
                "type": "job_update",
                "status": job.status,
                "completed": job.completed_keywords,
                "total": job.total_keywords,
            },
        },
    )

    # Prepare keywords list for async fetcher (avoid passing ORM objects into async loop)
    kw_objs = list(job.keywords.all())
    to_fetch = [{"id": str(k.id), "keyword": k.keyword} for k in kw_objs]

    # Mark all keywords as in_progress and notify
    for kw_obj in kw_objs:
        kw_obj.status = "in_progress"
        kw_obj.save()
        async_to_sync(channel_layer.group_send)(
            f"job_{job_id}",
            {
                "type": "job.progress",
                "payload": {
                    "type": "keyword_update",
                    "keyword_id": str(kw_obj.id),
                    "keyword": kw_obj.keyword,
                    "status": "in_progress",
                    "rank": None,
                    "found_url": None,
                    "completed": job.completed_keywords,
                    "total": job.total_keywords,
                },
            },
        )

    # Helper function to process a keyword result
    def process_keyword_result(res):
        """Process a single keyword result and update DB + broadcast"""
        kw_id = res["id"]
        try:
            kw_obj = JobKeyword.objects.get(pk=kw_id)
        except JobKeyword.DoesNotExist:
            logger.warning("JobKeyword %s not found for job %s", kw_id, job_id)
            return

        logger.info("Processing keyword result: keyword=%s, ok=%s, error=%s", res.get("keyword"), res.get("ok"), res.get("error"))
        
        if not res["ok"]:
            kw_obj.status = "failed"
            kw_obj.error = res.get("error")
            kw_obj.save()
            logger.warning("Keyword %s marked as failed: %s", kw_obj.keyword, res.get("error"))
            
            job.refresh_from_db()
            completed = job.keywords.exclude(status__in=["queued", "in_progress"]).count()
            job.completed_keywords = completed
            job.save()
            
            async_to_sync(channel_layer.group_send)(
                f"job_{job_id}",
                {
                    "type": "job.progress",
                    "payload": {
                        "type": "keyword_update",
                        "keyword_id": kw_id,
                        "keyword": kw_obj.keyword,
                        "status": "failed",
                        "rank": None,
                        "found_url": None,
                        "completed": completed,
                        "total": job.total_keywords,
                    },
                },
            )
            return

        serp = res["serp"] or {}
        rank = None
        found_url = None

        try:
            tasks_list = serp.get("tasks") or []
            if tasks_list and isinstance(tasks_list, list) and len(tasks_list) > 0:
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

                # filter only organic results
                organic_items = [it for it in items if (isinstance(it, dict) and (it.get("type") == "organic" or it.get("type_name") == "organic"))]
                if not organic_items:
                    organic_items = items

                # iterate top 10
                for idx, entry in enumerate(organic_items[:10], start=1):
                    url_candidate = entry.get("url") or entry.get("link") or entry.get("item_url") or entry.get("displayed_url")
                    if url_candidate and job.domain.lower() in url_candidate.lower():
                        rank = idx
                        found_url = url_candidate
                        break
        except Exception as e:
            logger.exception("Error parsing DataForSEO result for keyword %s: %s", kw_obj.keyword, e)

        if rank is None:
            kw_obj.status = "not_found"
        else:
            kw_obj.status = "done"
        kw_obj.rank = rank
        kw_obj.found_url = found_url
        kw_obj.serp_json = serp
        kw_obj.error = None
        kw_obj.save()

        # refresh job counters
        job.refresh_from_db()
        completed = job.keywords.exclude(status__in=["queued", "in_progress"]).count()
        job.completed_keywords = completed
        job.save()

        # broadcast per-keyword update
        async_to_sync(channel_layer.group_send)(
            f"job_{job_id}",
            {
                "type": "job.progress",
                "payload": {
                    "type": "keyword_update",
                    "keyword_id": kw_id,
                    "keyword": kw_obj.keyword,
                    "status": kw_obj.status,
                    "rank": kw_obj.rank,
                    "found_url": kw_obj.found_url,
                    "completed": completed,
                    "total": job.total_keywords,
                },
            },
        )

    # Run async fetching and process results incrementally as they complete
    try:
        # Create async function that processes results as they come in
        async def fetch_and_process_incremental():
            semaphore = asyncio.Semaphore(5)
            
            async def fetch_one_with_callback(item):
                async with semaphore:
                    # Use the existing fetch_one logic
                    result = {"id": item["id"], "keyword": item["keyword"], "ok": False, "serp": None, "error": None}
                    if not (DFS_LOGIN and DFS_PASSWORD):
                        result["error"] = "DFS_LOGIN/DFS_PASSWORD not set"
                        return result

                    post_url = "https://api.dataforseo.com/v3/serp/google/organic/task_post"
                    get_base = "https://api.dataforseo.com/v3/serp/google/organic/task_get/advanced"
                    timeout = httpx.Timeout(70.0)
                    
                    try:
                        async with httpx.AsyncClient(timeout=timeout, auth=(DFS_LOGIN, DFS_PASSWORD)) as client:
                            # POST task
                            payload = [{"language_name": "English", "location_name": "United States", "keyword": item["keyword"]}]
                            post_resp = await client.post(post_url, json=payload)
                            post_resp.raise_for_status()
                            post_json = post_resp.json()

                            task_id = None
                            try:
                                tasks = post_json.get("tasks") or []
                                if tasks and isinstance(tasks, list) and len(tasks) > 0:
                                    task_id = tasks[0].get("id") or tasks[0].get("task_id")
                            except Exception:
                                pass

                            if not task_id:
                                result["error"] = f"task_post did not return task id: {post_json}"
                                logger.error("DataForSEO task_post failed for keyword %s: %s", item["keyword"], post_json)
                                return result

                            # Poll for results
                            elapsed = 0.0
                            while elapsed < 60:
                                get_url = f"{get_base}/{task_id}"
                                get_resp = await client.get(get_url)
                                
                                if get_resp.status_code == 404:
                                    await asyncio.sleep(1.0)
                                    elapsed += 1.0
                                    continue
                                
                                try:
                                    get_resp.raise_for_status()
                                except Exception:
                                    await asyncio.sleep(1.0)
                                    elapsed += 1.0
                                    continue

                                get_json = get_resp.json()
                                tasks_list = get_json.get("tasks") or []
                               
                                if tasks_list and len(tasks_list) > 0:
                                    first_task = tasks_list[0]
                                    status_code = first_task.get("status_code")
                                    status = first_task.get("status") or first_task.get("task_status") or ""
                                    
                                    # Check if result exists (indicates task is ready)
                                    has_result = "result" in first_task and first_task.get("result") is not None
                                    
                                    # Log the response structure for debugging
                                    logger.info("DataForSEO response for keyword %s: status_code=%s, status=%s, has_result=%s", 
                                              item["keyword"], status_code, status, has_result)
                                    
                                    
                                    # Priority 1: If we have results, process them (even with warning status codes)
                                    if has_result:
                                        result["serp"] = get_json
                                        result["ok"] = True
                                        logger.info("DataForSEO task succeeded for keyword %s (has result, status_code=%s)", item["keyword"], status_code)
                                        return result
                                    
                                    # Priority 2: Check for explicit success status_code
                                    if status_code == 20000:
                                        result["serp"] = get_json
                                        result["ok"] = True
                                        logger.info("DataForSEO task succeeded for keyword %s (status_code=20000)", item["keyword"])
                                        return result
                                    
                                    # Priority 3: Check status string
                                    status_lower = str(status).lower()
                                    if status_lower in ("ready", "done", "completed", "success"):
                                        result["serp"] = get_json
                                        result["ok"] = True
                                        logger.info("DataForSEO task succeeded for keyword %s (status=%s)", item["keyword"], status)
                                        return result
                                    
                                    # Priority 4: Check for critical failures (status_code >= 50000 or explicit error status)
                                    if status_lower in ("failed", "error") or (status_code and status_code >= 50000):
                                        result["error"] = f"task status: {status} (code: {status_code})"
                                        result["serp"] = get_json
                                        logger.error("DataForSEO task failed for keyword %s: status=%s, code=%s", item["keyword"], status, status_code)
                                        return result
                                    
                                    # If status_code is 40602 or similar warning codes but no result yet, keep polling
                                    # (40602 might mean "task in progress" or "task ready with warnings")
                                    if status_code and 40000 <= status_code < 50000:
                                        logger.debug("DataForSEO task for keyword %s has warning code %s, continuing to poll", item["keyword"], status_code)
                                        await asyncio.sleep(1.0)
                                        elapsed += 1.0
                                        continue

                                await asyncio.sleep(1.0)
                                elapsed += 1.0

                            result["error"] = f"timeout waiting for task {task_id}"
                            return result

                    except Exception as e:
                        result["error"] = str(e)
                        logger.exception("Exception fetching SERP for keyword %s: %s", item["keyword"], e)
                        return result

            # Create tasks and process as they complete
            tasks = [fetch_one_with_callback(item) for item in to_fetch]
            
            # Wrap process_keyword_result to run in sync context
            process_keyword_result_async = sync_to_async(process_keyword_result, thread_sensitive=True)
            
            # Process results as they complete (incremental updates)
            for coro in asyncio.as_completed(tasks):
                result = await coro
                # Process immediately when result is ready (in sync context)
                await process_keyword_result_async(result)
        
        # Run async fetch with incremental processing
        asyncio.run(fetch_and_process_incremental())
            
    except Exception as e:
        logger.exception("Async fetch failed for job %s: %s", job_id, e)
        # mark job failed
        job.status = "failed"
        job.save()
        async_to_sync(channel_layer.group_send)(
            f"job_{job_id}",
            {
                "type": "job.progress",
                "payload": {"type": "job_complete", "status": job.status, "completed": job.completed_keywords, "total": job.total_keywords},
            },
        )
        return

    # Finalize job status
    job.refresh_from_db()
    if job.keywords.filter(status="failed").exists():
        job.status = "failed"
    else:
        job.status = "finished"
    job.completed_keywords = job.keywords.exclude(status__in=["queued", "in_progress"]).count()
    job.save()

    # broadcast completion
    async_to_sync(channel_layer.group_send)(
        f"job_{job_id}",
        {
            "type": "job.progress",
            "payload": {"type": "job_complete", "status": job.status, "completed": job.completed_keywords, "total": job.total_keywords},
        },
    )
