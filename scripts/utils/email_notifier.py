import os
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

from utils.logger import get_logger

logger = get_logger("email_notifier")


def send_email(stage: str, status: str, run_date: str, project_id: str, bucket_name: str, details: str = ""):
    """
    Sends a pipeline status email via Gmail SMTP.
    stage      : 'Silver' or 'Gold'
    status     : 'SUCCESS' or 'FAILED'
    run_date   : pipeline run date string
    project_id : GCP project ID
    bucket_name: GCS bucket name
    details    : row counts on success, traceback on failure
    """
    try:
        sender_email    = os.environ["SENDER_EMAIL"]
        sender_password = os.environ["SENDER_PASSWORD"]
        receiver_email  = os.environ["RECEIVER_EMAIL"]

        subject = f"[Medallion Pipeline] {stage} | {status} | {run_date}"

        body = f"""
Pipeline Run Report
-------------------
Stage      : {stage}
Status     : {status}
Run Date   : {run_date}
Project    : {project_id}
Bucket     : {bucket_name}

Details:
{details}
        """

        msg = MIMEMultipart()
        msg["From"]    = sender_email
        msg["To"]      = receiver_email
        msg["Subject"] = subject
        msg.attach(MIMEText(body, "plain"))

        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
            server.login(sender_email, sender_password)
            server.sendmail(sender_email, receiver_email, msg.as_string())

        logger.info(f"Email sent | stage={stage} | status={status}")

    except Exception as e:
        logger.warning(f"Email sending failed: {e}")