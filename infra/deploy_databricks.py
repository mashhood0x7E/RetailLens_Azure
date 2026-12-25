"""Import notebooks and configure Databricks secret access without printing credentials."""
import argparse
import base64
import json
import subprocess
import urllib.error
import urllib.request
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--group", default="rg-retaillens-azure")
parser.add_argument("--workspace", default="retaillens233807-dbx")
parser.add_argument("--storage", default="retaillens233807lake")
parser.add_argument("--factory", default="retaillens233807-adf")
parser.add_argument("--run-direct", action="store_true")
parser.add_argument("--skip-setup", action="store_true")
parser.add_argument("--node", default="Standard_DS3_v2")
parser.add_argument("--runtime", default="15.4.x-scala2.12")
args = parser.parse_args()

def az(*cmd):
    return json.loads(subprocess.check_output(["az", *cmd, "--only-show-errors", "-o", "json"],text=True))

ws = az("databricks","workspace","show","-g",args.group,"-n",args.workspace)
host = "https://" + ws["workspaceUrl"]
token = az("account","get-access-token","--resource","2ff814a6-3304-4ab8-85cb-cd0e6f879c1d")["accessToken"]
mgmt = az("account","get-access-token","--resource","https://management.core.windows.net/")["accessToken"]
def request(path,body=None,method=None,allowed=()):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(host+path,data=data,method=method,
        headers={"Authorization":"Bearer "+token,"X-Databricks-Azure-SP-Management-Token":mgmt,
                 "X-Databricks-Azure-Workspace-Resource-Id":ws["id"],"Content-Type":"application/json"})
    try:
        with urllib.request.urlopen(req,timeout=90) as resp:
            return json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        detail=exc.read().decode()
        if exc.code not in allowed:
            raise RuntimeError(f"{path}: HTTP {exc.code}: {detail}") from None
        return {"error": detail}

if not args.skip_setup:
    request("/api/2.0/workspace/mkdirs",{"path":"/Shared/RetailLens"})
    request("/api/2.0/secrets/scopes/create",{"scope":"retaillens"},allowed=(400,))
    key = az("storage","account","keys","list","-g",args.group,"-n",args.storage)[0]["value"]
    request("/api/2.0/secrets/put",{"scope":"retaillens","key":"storage-key","string_value":key})
    for file in (Path(__file__).resolve().parents[1]/"databricks").glob("*.py"):
        request("/api/2.0/workspace/import",{"path":"/Shared/RetailLens/"+file.stem,"format":"SOURCE",
            "language":"PYTHON","overwrite":True,"content":base64.b64encode(file.read_bytes()).decode()})
    print("Notebooks uploaded.")
    print("Available node types:", [n["node_type_id"] for n in request("/api/2.0/clusters/list-node-types").get("node_types",[]) if n.get("num_cores",0)<=4][:35])
if args.run_direct:
    cluster={"spark_version":args.runtime,"node_type_id":args.node,"num_workers":0,
        "spark_conf":{"spark.databricks.cluster.profile":"singleNode","spark.master":"local[*, 4]"},
        "custom_tags":{"ResourceClass":"SingleNode"}}
    res=request("/api/2.1/jobs/runs/submit",{"run_name":"RetailLens batch and replay","timeout_seconds":3600,
        "job_clusters":[{"job_cluster_key":"retail_compute","new_cluster":cluster}],"tasks":[{"task_key":"batch","job_cluster_key":"retail_compute","notebook_task":{"notebook_path":"/Shared/RetailLens/retail_pipeline","base_parameters":{"storage":args.storage}}},
                 {"task_key":"stream","depends_on":[{"task_key":"batch"}],"job_cluster_key":"retail_compute",
                  "notebook_task":{"notebook_path":"/Shared/RetailLens/replay_stream","base_parameters":{"storage":args.storage}}}]})
    print("Run ID:",res["run_id"])



