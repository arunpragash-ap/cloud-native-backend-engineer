"""Transfer only application/test sources through SSM. Run from the repository root."""
import base64
import io
import json
import shlex
import subprocess
import sys
import tarfile
import time
STACK="fulfillment-demo-t05"
def aws(*args):
    return json.loads(subprocess.check_output(["aws","--region","ap-south-1",*args,"--output","json"]))
def send(host, commands):
    job=aws("ssm","send-command","--instance-ids",host,"--document-name","AWS-RunShellScript",
            "--parameters",json.dumps({"commands":["set -eu",*commands],"executionTimeout":["900"]}))["Command"]["CommandId"]
    print("SSM invocation",job,flush=True)
    for i in range(100):
        time.sleep(5)
        reply=aws("ssm","get-command-invocation","--instance-id",host,"--command-id",job)
        if reply["Status"] not in ("Pending","Delayed","InProgress"):
            for field in ("StandardOutputContent","StandardErrorContent"):
                print(reply[field][-3000:],flush=True)
            if reply["Status"]!="Success": raise RuntimeError(reply["Status"])
            return
    raise RuntimeError("SSM verification timed out")
def pack():
    buff=io.BytesIO()
    with tarfile.open(fileobj=buff,mode="w:gz") as tar:
        for path in ["requirements.txt","Dockerfile",".dockerignore","app","db","tests","infra/aws/verify-host.sh"]:
            tar.add(path,filter=lambda info: None if "__pycache__" in info.name else info)
    return base64.b64encode(buff.getvalue()).decode()
if __name__=="__main__":
    host = aws("cloudformation", "describe-stack-resource", "--stack-name", STACK,
               "--logical-resource-id", "Host")["StackResourceDetail"]["PhysicalResourceId"]
    if sys.argv[1:] == ["prepare"]:
        blob = pack()
        for start in range(0, len(blob), 16000):
            cmd = "mkdir -p /opt/fulfillment-demo; cd /opt/fulfillment-demo; "
            redirect = " > " if start == 0 else " >> "
            send(host, [cmd + "printf %s " + shlex.quote(blob[start:start+16000]) + redirect + "source.b64"])
        send(host, ["cd /opt/fulfillment-demo", "base64 -d source.b64 | tar xz",
                    "chmod -R a+rX app db tests", "cloud-init status --wait",
                    "docker build -t fulfillment-demo ."])
    elif sys.argv[1:] == ["verify"]:
        stack = aws("cloudformation", "describe-stacks", "--stack-name", STACK)["Stacks"][0]
        out = {row["OutputKey"]: row["OutputValue"] for row in stack["Outputs"] if row["OutputKey"] != "HostId"}
        endpoints = "\n".join(f"{k}={shlex.quote(v)}" for k, v in out.items())
        send(host, ["cd /opt/fulfillment-demo", "printf '%s\\n' " + shlex.quote(endpoints) + " > endpoints.env",
                    "bash infra/aws/verify-host.sh"])
    else:
        sys.exit("Usage: python3 infra/aws/run-checks.py prepare|verify")
