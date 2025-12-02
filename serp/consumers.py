import json
from channels.generic.websocket import AsyncWebsocketConsumer

class JobProgressConsumer(AsyncWebsocketConsumer):
    async def connect(self):
        self.job_id = self.scope['url_route']['kwargs']['job_id']
        self.group_name = f"job_{self.job_id}"
        await self.channel_layer.group_add(self.group_name, self.channel_name)
        await self.accept()

    async def disconnect(self, code):
        await self.channel_layer.group_discard(self.group_name, self.channel_name)

    async def receive(self, text_data):
        pass

    async def job_progress(self, event):
        """
        Handler for job.progress messages from Celery tasks.
        Channels group_send expects handler name with dots replaced by underscores;
        our tasks use "job.progress" type, which maps to job_progress here.
        """
        payload = event.get('payload')
        await self.send(text_data=json.dumps(payload))
