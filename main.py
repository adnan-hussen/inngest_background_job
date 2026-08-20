from fastapi import FastAPI, HTTPException, status
import logging
import inngest
import inngest.fast_api
from datetime import timedelta
import uuid
from pydantic import BaseModel

reports_db:dict[str, dict] = {}

class CreateReportRequest(BaseModel):
    topic: str

app = FastAPI()

inngest_client = inngest.Inngest(
    app_id = "report-api",
    logger = logging.getLogger("uvicorn"),
    is_production=False
)

@inngest_client.create_function(
        fn_id = "make-report",
        trigger = inngest.TriggerEvent(event = "report/requested"),
        retries = 2
    )


async def make_report(ctx: inngest.Context) -> dict:
    report_id = str(ctx.event.data["id"])
    topic = str(ctx.event.data["topic"])

    await ctx.step.sleep("do-the-slow-work", timedelta(seconds=8))

    async def build_report():
        if topic.strip().lower() == "fail":
            raise RuntimeError("The report oven is broken!")
        reports_db[report_id]["status"] = "done"
        reports_db[report_id]["result"] = f"Report on {topic} ready."
        return reports_db[report_id]
    return await ctx.step.run("build-report", build_report)


@app.post("/reports", status_code=status.HTTP_202_ACCEPTED)
async def create_reports(payload: CreateReportRequest):
    if not payload.topic or payload.topic.strip() == "":
        raise HTTPException(status_code=400, detail="Topic must not be empty.")
    report_id = str(uuid.uuid4())
    reports_db[report_id] = {
        "id": report_id,
        "topic": payload.topic,
        "status": "pending",
        "result": None
    }
    await inngest_client.send(
        inngest.Event(
            name="report/requested",
            data={"id": report_id, "topic": payload.topic})
    )
    return {"id": report_id, "status": "pending"}


@app.get("/reports/{report_id}", status_code=status.HTTP_200_OK)
def get_report(report_id: str):
    if report_id not in reports_db:
        raise HTTPException(status_code=404, detail="Not found")
    return reports_db[report_id]


@inngest_client.create_function(
        fn_id="heartbeat",
        trigger=inngest.TriggerCron(cron="* * * * *"))
async def heartbeat(ctx: inngest.Context) -> None:
    async def log_summary():
        pending = sum(1 for r in reports_db.values() if r["status"] == "pending")
        done = sum(1 for r in reports_db.values() if r["status"] == "done")
        print(f"[CRON HEARTBEAT] Reports summary -> Pending: {pending}, Done: {done}")

    await ctx.step.run("log-summary", log_summary)

inngest.fast_api.serve(app, inngest_client, [make_report, heartbeat])

@app.get("/health")
def get_health():
    return {"status":"ok"}