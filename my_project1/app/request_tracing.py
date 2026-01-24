from flask import g, request
from main import app5
import uuid


@app5.before_request
def attach_request_id():
    request_id = request.headers.get('X-Request-Id')

    if not request_id:
        request_id = str(uuid.uuid4())

    g.request_id = request_id


@app5.after_request
def add_request_id_header(response):
    response.headers['X-Request-Id'] = g.request_id

    return response