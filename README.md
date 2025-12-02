# ValueSERP API Integration & CSV Export

A Django-based SEO backend application that accepts a domain and keywords, runs background SERP (Search Engine Results Page) fetch jobs using the DataForSEO API, and streams live progress updates to the browser over WebSockets. The application tracks domain rankings for specified keywords and exports results as CSV.

## Features

- **Background Job Processing**: Celery-based asynchronous task processing
- **Real-time Updates**: Live progress updates via WebSockets (Django Channels)
- **Concurrent API Calls**: Maximum 5 parallel SERP HTTP requests
- **Top 10 SERP Analysis**: Checks if domain appears in top 10 organic results
- **CSV Export**: Download comprehensive results with top 10 SERP data
- **Beautiful UI**: Modern Bootstrap-based interface with progress bars
- **Error Handling**: Robust error handling for failed API calls

## Technology Stack

- **Backend**: Django 5.2.8, Django REST Framework
- **Task Queue**: Celery with Redis broker
- **WebSockets**: Django Channels with Redis channel layer
- **Async HTTP**: httpx with asyncio
- **ASGI Server**: Daphne
- **Database**: SQLite (default, can be configured for PostgreSQL)
- **Frontend**: Bootstrap 5.3, Vanilla JavaScript

## Requirements

- **Python**: 3.10 or higher
- **Redis**: 7.0 or higher (for Celery broker and Channels)
- **pip**: Python package manager

## Installation & Setup

### 1. Clone the Repository

```bash
git clone https://github.com/pythrohit/python-coding-test.git
cd valueserp_project
```

### 2. Create Virtual Environment

```bash
python3.10 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Environment Configuration

Create a `.env` file in the project root directory:

```bash
cp .env.example .env  # If .env.example exists
# Or create .env manually
```

Add the following environment variables to `.env`:

```env
# DataForSEO API Credentials
DFS_LOGIN=your_dataforseo_login
DFS_PASSWORD=your_dataforseo_password

# Django Settings
DJANGO_SECRET_KEY=your-secret-key-here
DEBUG=False
ALLOWED_HOSTS=127.0.0.1,localhost

# Redis Configuration
REDIS_URL=redis://127.0.0.1:6379/0
CELERY_BROKER_URL=redis://127.0.0.1:6379/0
```

**Important**: 
- Get your DataForSEO credentials from [https://app.dataforseo.com/](https://app.dataforseo.com/)


### 5. Start Redis

Using Docker:

```bash
docker run -p 6379:6379 -d redis:7
```

Or install Redis locally and start the service:

```bash
# On Ubuntu/Debian
sudo apt-get install redis-server
sudo systemctl start redis

# On macOS
brew install redis
brew services start redis
```

### 6. Database Migration

```bash
python manage.py migrate
```

(Optional) Create a superuser for Django admin:

```bash
python manage.py createsuperuser
```

## Running the Application

### Start Celery Worker

Open a terminal and run:

```bash
celery -A valueserp worker -l info
```

The worker will process background SERP fetch jobs.

### Start Django Server

Open another terminal and run:

```bash
daphne -b 0.0.0.0 -p 8000 valueserp.asgi:application
```

Or using Django's development server (for testing only, not recommended for WebSockets):

```bash
python manage.py runserver
```

### Access the Application

Open your browser and navigate to:

```
http://127.0.0.1:8000/
```

## Usage

### 1. Submit a Job

1. Enter a **domain** (e.g., `github.com` - without http:// or https://)
2. Enter **keywords** (up to 20 keywords, one per line or comma-separated)
3. Click **"Start SERP Analysis"**

### 2. Monitor Progress

- Watch the **progress bar** update in real-time
- View individual keyword status in the results table
- See live updates as each keyword is processed

### 3. Download Results

Once the job completes:
- Click **"Download CSV Report"** button
- CSV includes:
  - Keyword
  - Status (done/failed/not_found)
  - Domain rank (1-10 if found)
  - Found URL
  - Top 10 SERP results (JSON format)

## API Endpoints

### Create Job
```
POST /api/jobs/
Content-Type: application/json

{
  "domain": "example.com",
  "keywords": "keyword1\nkeyword2, keyword3"
}
```

### Get Job Status
```
GET /api/jobs/{job_id}/
```

### Download CSV
```
GET /api/jobs/{job_id}/download_csv/
```

### WebSocket Connection
```
ws://localhost:8000/ws/jobs/{job_id}/
```

## Testing

### Sample Test Data

**Domain**: `github.com`

**Keywords**:
```
git
version control
code repository
open source
software development
```

### Verify Functionality

1. **Search Functionality**: Submit a job and verify keywords are processed
2. **CSV Download**: Complete a job and download the CSV file
3. **Real-time Updates**: Watch progress bar and keyword status update live
4. **Error Handling**: Test with invalid domain or API credentials



### Concurrency Settings

- **Maximum parallel SERP requests**: 5 (configured in `serp/tasks.py`)
- **Maximum keywords per job**: 20
- **SERP API timeout**: 60 seconds per keyword

### DataForSEO API

The application uses DataForSEO's Google Organic SERP API:
- **Endpoint**: `https://api.dataforseo.com/v3/serp/google/organic/`
- **Authentication**: Basic Auth (login/password)
- **Task Flow**: POST task → Poll for results → Process results
