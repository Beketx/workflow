from fastapi import FastAPI
from workflow_app.api.routes import router
from workflow_app.app_context import init_context, get_orchestrator, get_workers

app = FastAPI()
app.include_router(router)


@app.on_event("startup")
async def startup_event():
    init_context()
    # Start orchestrator and workers background loops
    await get_orchestrator().start()
    await get_workers().start()


@app.get("/")
async def root():
    return {"message": "OK"}


@app.get("/hello/{name}")
async def say_hello(name: str):
    return {"message": f"Hello {name}"}
