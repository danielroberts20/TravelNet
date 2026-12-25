# The training container for the location models. TravelNet builds it on the PC when a file in this folder changes
# (server/app/compute/pc_job.py ensure_image) and runs it with no network and a read-only job folder at /job.
FROM python:3.12-slim
COPY requirements.txt /opt/requirements.txt
RUN pip install --no-cache-dir -r /opt/requirements.txt
COPY train_entry.py /opt/train_entry.py
ENV HOME=/tmp
CMD ["python", "/opt/train_entry.py", "/job"]
