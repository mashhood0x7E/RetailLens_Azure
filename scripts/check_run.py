"""Fetch a Databricks job state without exposing Azure access tokens."""
import json
import subprocess
import sys
import urllib.request

def az(*cmd):
    return json.loads(subprocess.check_output(["az",*cmd,"--only-show-errors","-o","json"],text=True))
ws=az("databricks","workspace","show","-g","rg-retaillens-azure","-n","retaillens233807-dbx")
token=az("account","get-access-token","--resource","2ff814a6-3304-4ab8-85cb-cd0e6f879c1d")["accessToken"]
url="https://"+ws["workspaceUrl"]+"/api/2.1/jobs/runs/get?run_id="+sys.argv[1]
req=urllib.request.Request(url,headers={"Authorization":"Bearer "+token})
with urllib.request.urlopen(req,timeout=90) as response:
    data=json.load(response)
print(json.dumps({"run_id":data.get("run_id"),"state":data.get("state"),"tasks":[
    {"task_key":x.get("task_key"),"state":x.get("state"),"run_id":x.get("run_id")}
    for x in data.get("tasks",[])]},indent=2))
