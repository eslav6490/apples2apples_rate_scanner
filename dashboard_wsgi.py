"""Authenticated HTTPS entry point for Gunicorn on the LAN."""

from ipaddress import ip_address, ip_network
import os

from flask import Response, abort, request
from werkzeug.security import check_password_hash

from app import app


DASHBOARD_HOST = os.environ["DASHBOARD_HOST"]
DASHBOARD_ORIGIN = f"https://{DASHBOARD_HOST}"
HOME_LAN = ip_network(os.environ["DASHBOARD_LAN"])
PASSWORD_HASH = os.environ["DASHBOARD_PASSWORD_HASH"]
app.config["SESSION_COOKIE_SECURE"] = True


@app.before_request
def authorize_dashboard():
    if request.host != DASHBOARD_HOST or ip_address(request.remote_addr) not in HOME_LAN:
        abort(403)
    if request.method == "POST" and request.headers.get("Origin") != DASHBOARD_ORIGIN:
        abort(403)
    credentials = request.authorization
    if (
        credentials is None
        or credentials.type != "basic"
        or credentials.username != "admin"
        or not check_password_hash(PASSWORD_HASH, credentials.password or "")
    ):
        return Response(
            "Enter your Apples to Apples dashboard credentials.",
            status=401,
            headers={"WWW-Authenticate": 'Basic realm="Apples to Apples"'},
        )


@app.after_request
def prevent_caching_and_embedding(response):
    response.headers["Cache-Control"] = "no-store"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response
