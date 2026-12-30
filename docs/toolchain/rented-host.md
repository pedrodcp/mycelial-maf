# Rented test computer in AWS

The load tests need [24 processors, 64 GiB of memory and a 200 GiB disk](../../.scratch/framework/workload-and-release.md#fifty-agent-capacity-profile).
This guide rents such a computer for some hours, and then deletes it.

**You pay from step 2 until step 6.** Do not start before the tests are ready to run.

| Part | Price in Stockholm (`eu-north-1`), 29 December 2026, without tax |
| --- | --- |
| `c7i.8xlarge`: 32 processors, 64 GiB | $1.5288 for each hour that it runs |
| 200 GiB disk | About $0.55 for each day, also while the computer is stopped |
| Public address | About $0.005 for each hour that the computer runs |

[`test_host.yaml`](../../tools/test_host.yaml) describes the computer:

- No connection from the internet can come in. You open a terminal through the AWS website.
- Only a person who can sign in to the AWS account with enough rights can open this terminal.
- The computer has no right to read or change other parts of the AWS account.
- The disk is encrypted. The files in this repository contain no key and no account number.
- AWS stops it each day at 22:00 Lisbon time, also if the computer does not answer.
- It stops itself after two hours if the setup fails.

The account needs a limit of 32 or more for "Running On-Demand Standard" processors, no other
running computer that uses this limit, and the default network of the region.

## 1. Set the cost alert

Open [CloudShell](https://eu-north-1.console.aws.amazon.com/cloudshell/home?region=eu-north-1).
Set your address in the first line. AWS then sends an email when the account reaches $25 and
$50 in one month.

```sh
email="you@example.com"
alert() { printf '{"Notification":{"NotificationType":"ACTUAL","ComparisonOperator":"GREATER_THAN","Threshold":%s},"Subscribers":[{"SubscriptionType":"EMAIL","Address":"%s"}]}' "$1" "$email"; }
aws budgets create-budget --region us-east-1 \
  --account-id "$(aws sts get-caller-identity --query Account --output text)" \
  --budget '{"BudgetName":"maf-test-host","BudgetType":"COST","TimeUnit":"MONTHLY","BudgetLimit":{"Amount":"50","Unit":"USD"},"CostTypes":{"IncludeCredit":false,"IncludeRefund":false}}' \
  --notifications-with-subscribers "[$(alert 50),$(alert 100)]"
```

The alert counts the complete account and can come many hours late. It does not stop anything.

## 2. Start the computer

In the same CloudShell window. Set the full commit (40 characters) that you want to test in
the first line. The computer then installs exactly this version:

```sh
commit=<full commit>
curl -fsSLO "https://raw.githubusercontent.com/pedrodcp/mycelial-maf/$commit/tools/test_host.yaml"
aws cloudformation deploy --region eu-north-1 --stack-name maf-test-host \
  --template-file test_host.yaml --capabilities CAPABILITY_IAM \
  --parameter-overrides "Commit=$commit"
aws cloudformation describe-stacks --region eu-north-1 --stack-name maf-test-host \
  --query 'Stacks[0].Outputs[0].OutputValue' --output text
```

The last command shows the address of the terminal. To select another stop hour, add
`StopHour=20` at the end of the `deploy` command. If `deploy` fails, do step 6.

## 3. Wait for the setup

Open the terminal address. Wait until the last line is `MAF test computer is ready`:

```sh
sudo tail -f /var/log/maf-test-host.log
```

The list above that line is the record of the computer. The last Docker line must say
`systemd cgroup v2`, without a warning.

## 4. Use it

```sh
sudo -iu ubuntu
cd mycelial-maf
.venv/bin/python tools/check.py
```

To let Claude work there, install Claude Code, sign in, and start
[Remote Control](https://code.claude.com/docs/en/remote-control) in `tmux`, so that it stays on
when you close the window:

```sh
curl -fsSL https://claude.ai/install.sh | bash
tmux
claude          # sign in with /login, then type /exit
claude remote-control
```

## 5. Stop it for a pause

```sh
aws cloudformation describe-stack-resource --region eu-north-1 --stack-name maf-test-host \
  --logical-resource-id Host --query StackResourceDetail.PhysicalResourceId --output text
aws ec2 stop-instances --region eu-north-1 --instance-ids <the name that the first command shows>
```

Use `start-instances` to continue. The files stay, but the programs must start again.

## 6. Delete all of it

**This removes the disk and cannot be undone. First copy the test results to another place.**
If you signed in to Claude Code on the computer, type `/logout` there first.

Results stay on the computer until you copy them. This repository is public: read them before
you add them to it.

In CloudShell:

```sh
aws cloudformation delete-stack --region eu-north-1 --stack-name maf-test-host
aws cloudformation wait stack-delete-complete --region eu-north-1 --stack-name maf-test-host
```

Then check. The first command must show only `terminated` or nothing. The second must show
nothing of 200 GiB:

```sh
aws ec2 describe-instances --region eu-north-1 --filters Name=tag:Name,Values=maf-test-host \
  --query 'Reservations[].Instances[].State.Name' --output text
aws ec2 describe-volumes --region eu-north-1 --query 'Volumes[].[VolumeId,Size,State]' --output text
```

Look at the [bill](https://console.aws.amazon.com/billing/home#/bills) two days later. Then
delete the cost alert:

```sh
aws budgets delete-budget --region us-east-1 --budget-name maf-test-host \
  --account-id "$(aws sts get-caller-identity --query Account --output text)"
```

## What is tested

- The setup script completed on a clean Ubuntu 24.04 system in a container, and the project
  checks passed there. The container needed two small repairs, and it had cgroup v1, so Docker
  without root rights ran there without resource limits. The [restricted workers workflow](../../.github/workflows/restricted-workers.yml)
  uses the same Docker steps on a real Ubuntu 24.04 machine.
- Amazon's checker `cfn-lint` accepts the AWS file for `eu-north-1`.
- Nothing was started in AWS yet. The first start is also the first test of these steps.
