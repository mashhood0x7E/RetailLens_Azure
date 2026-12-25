"""Publish ADF orchestration of an existing Databricks job with managed identity."""
import argparse
import json
import subprocess

parser=argparse.ArgumentParser()
parser.add_argument("--group",default="rg-retaillens-azure")
parser.add_argument("--factory",default="retaillens233807-adf")
parser.add_argument("--workspace",default="retaillens233807-dbx")
parser.add_argument("--job-id",default="540003540097745")
args=parser.parse_args()

def az(*cmd):
    return json.loads(subprocess.check_output(["az",*cmd,"--only-show-errors","-o","json"],text=True))

subscription=az("account","show")["id"]
base=f"/subscriptions/{subscription}/resourceGroups/{args.group}/providers"
workspace=az("resource","show","-g",args.group,"-n",args.workspace,"--resource-type","Microsoft.Databricks/workspaces")
def arm(method,resource,body=None):
    url=f"https://management.azure.com{base}/Microsoft.DataFactory/factories/{args.factory}/{resource}?api-version=2018-06-01"
    cmd=["rest","--method",method,"--url",url]
    if body:
        cmd+=["--body",json.dumps(body)]
    return az(*cmd)

arm("put","linkedservices/DatabricksJobWorkspace",{"properties":{
    "type":"AzureDatabricks","typeProperties":{"domain":"https://"+workspace["properties"]["workspaceUrl"],
    "authentication":"MSI","workspaceResourceId":workspace["id"]}}})
existing=arm("get","pipelines/RetailLensBatch")
copy=next(a for a in existing["properties"]["activities"] if a["name"]=="CopyHistoricalTransactions")
job={"name":"RunRetailLensDatabricksJob","type":"DatabricksJob",
    "dependsOn":[{"activity":"CopyHistoricalTransactions","dependencyConditions":["Succeeded"]}],
    "policy":{"timeout":"0.01:30:00","retry":0},
    "linkedServiceName":{"referenceName":"DatabricksJobWorkspace","type":"LinkedServiceReference"},
    "typeProperties":{"jobID":args.job_id}}
arm("put","pipelines/RetailLensEndToEnd",{"properties":{"activities":[copy,job]}})
print("Published RetailLensEndToEnd")
