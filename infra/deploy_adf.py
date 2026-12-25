"""Deploy the ADF linked services, binary copy, and Databricks notebook activity."""
import argparse
import json
import subprocess
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--group", default="rg-retaillens-azure")
parser.add_argument("--factory", default="retaillens233807-adf")
parser.add_argument("--storage", default="retaillens233807lake")
parser.add_argument("--workspace", default="retaillens233807-dbx")
parser.add_argument("--node", default="Standard_DS3_v2")
parser.add_argument("--runtime", default="15.4.x-scala2.12")
parser.add_argument("--copy-only", action="store_true")
args = parser.parse_args()

def az(*cmd):
    return json.loads(subprocess.check_output(["az", *cmd, "--only-show-errors", "-o", "json"], text=True))

subscription = az("account","show")["id"]
base = f"/subscriptions/{subscription}/resourceGroups/{args.group}/providers/Microsoft.DataFactory/factories/{args.factory}"
def put(kind, name, properties):
    return az("rest","--method","put","--url",f"https://management.azure.com{base}/{kind}/{name}?api-version=2018-06-01",
              "--body",json.dumps({"properties":properties}))

put("linkedservices","LakeStorage",{
    "type":"AzureBlobFS",
    "typeProperties":{"url":f"https://{args.storage}.dfs.core.windows.net"}
})
for name,container,folder in [("LandingFile","landing",""),("BronzeFile","lake","bronze")]:
    location={"type":"AzureBlobFSLocation","fileSystem":container,"fileName":"transactions.csv"}
    if folder:
        location["folderPath"]=folder
    put("datasets",name,{"type":"Binary","linkedServiceName":{"type":"LinkedServiceReference","referenceName":"LakeStorage"},"typeProperties":{"location":location}})
activities=[{
    "name":"CopyHistoricalTransactions","type":"Copy","dependsOn":[],
    "policy":{"timeout":"0.01:00:00","retry":1,"retryIntervalInSeconds":30},
    "inputs":[{"referenceName":"LandingFile","type":"DatasetReference"}],
    "outputs":[{"referenceName":"BronzeFile","type":"DatasetReference"}],
    "typeProperties":{"source":{"type":"BinarySource","storeSettings":{"type":"AzureBlobFSReadSettings","recursive":False}},
                      "sink":{"type":"BinarySink","storeSettings":{"type":"AzureBlobFSWriteSettings"}}}
}]
if not args.copy_only:
    workspace=az("databricks","workspace","show","-g",args.group,"-n",args.workspace)
    put("linkedservices","AzureDatabricks",{"type":"AzureDatabricks","typeProperties":{
        "domain":f"https://{workspace['workspaceUrl']}","authentication":"MSI","workspaceResourceId":workspace["id"],
        "newClusterNodeType":args.node,"newClusterVersion":args.runtime,"newClusterNumOfWorker":"0",
        "newClusterSparkConf":{"spark.databricks.cluster.profile":"singleNode","spark.master":"local[*, 4]"},
        "newClusterCustomTags":{"ResourceClass":"SingleNode"}}})
    activities.append({
        "name":"TransformRetail","type":"DatabricksNotebook",
        "dependsOn":[{"activity":"CopyHistoricalTransactions","dependencyConditions":["Succeeded"]}],
        "policy":{"timeout":"0.01:30:00","retry":0},
        "linkedServiceName":{"referenceName":"AzureDatabricks","type":"LinkedServiceReference"},
        "typeProperties":{"notebookPath":"/Shared/RetailLens/retail_pipeline","baseParameters":{"storage":args.storage}}
    })
put("pipelines","RetailLensBatch",{"activities":activities})
print("Deployed pipeline RetailLensBatch")
