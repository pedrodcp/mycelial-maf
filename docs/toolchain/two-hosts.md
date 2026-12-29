# Two-host TLS test

[`test_two_hosts.py`](../../tests/integration/test_two_hosts.py) lets two owners on two
computers do one task with each other. All product traffic between the computers is HTTPS.

| Host | Runs | Memory |
| --- | --- | --- |
| A | Network service and its issuer, requester, `profile.csv` provider, one database, the test | About 5 GiB |
| B | `checksum.bytes` owner: its own issuer, database, certificate authority, files, agent and worker | About 4 GiB |

The memory values are estimates from the container limits.

The test shows:

- Two running kernels, two database clusters, one commit, and clocks that agree.
- A connection to host B fails without the certificate authority of its owner.
- Host B refuses the sign-in of each owner of host A and of the network administrator.
- Host B answers its health probes only to itself.
- Host A finds the provider, asks for work and sends the input. The worker on host B runs.
  Host B sends the result to host A, and the requester's owner reads it.

It does not show restricted workers, Windows host security or performance.

## Valid hosts

Each host needs a Linux kernel of its own, Docker, and the tools of the
[identity guide](service-identity.md#reproduce). x86-64 and ARM64 are possible. A Linux
virtual machine on a Mac (Lima) and WSL version 2 on Windows are valid. Two containers or two
network namespaces on one kernel are not: the test refuses them.

## Names and ports

| Name | Ports | Who connects |
| --- | --- | --- |
| `host-a.test` | 42000–42019 | Host B |
| `host-b.test` | 43000–43001 (public and owner listener) | Host A |
| `host-b.test` | 42999 (issuer of this owner) | Only host B: do not open it |
| `host-b.test` | SSH | Host A, to start the owner's side |

The database ports stay on loopback. Open these ports only on a private network, only for the
address of the other host, and close them after the test. The keys and certificates are new
for each run and are removed at its end.

Put both names in `/etc/hosts` **inside** each Linux system. A host uses `127.0.0.1` for its
own name, and the network address of the other computer for the other name.

## Prepare each host

Use the same commit on both. Install the [frozen environment](README.md), then build the
image for this processor:

```sh
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-two-hosts:local"))'
```

Put the settings of this host in a file `two-hosts.env` outside the checkout:

```sh
export MYCELIAL_SERVICE_IMAGE=mycelial-two-hosts:local
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2
export MYCELIAL_FIXTURE_HOST=host-a.test      # host-b.test on host B
export MYCELIAL_FIXTURE_PORTS=42000-42019     # 42999-43001 on host B
```

Add the directory of `javac` 21.0.13 to `PATH` in this file if it is not there.

### Host A in Lima on a Mac

Lima forwards guest ports to the Mac's loopback address only. Add this rule with
`limactl edit`, then start the machine again:

```yaml
portForwards:
- guestPortRange: [42000, 42019]
  hostIP: "<IPv4 address of the Mac on this network>"
```

Do not use `0.0.0.0`: Lima 2.3.2 then listened on the Mac's IPv6 addresses too, and the filter
below covers IPv4 only. If the address of the Mac changes, change the rule.

The rule opens the ports to each device on the network. Before you start the machine again,
let the Mac accept only host B. Set the address, and use the name of the Wi-Fi interface if it
is not `en0`:

```sh
echo "block in quick on en0 proto tcp from ! <address of host B> to any port 42000:42019" \
  | sudo pfctl -a com.apple/maf-two-hosts -f -
sudo pfctl -E    # write down the token
sudo pfctl -a com.apple/maf-two-hosts -s rules
```

### Host B in WSL 2 on Windows 10

Windows 10 has no mirrored network mode, so Windows must
[forward the ports](https://learn.microsoft.com/en-us/windows/wsl/networking) to WSL. In
Ubuntu, install `openssh-server`, let it listen on port 2222, and allow only key sign-in.
Keep one Ubuntu window open during the test.

Run this in PowerShell as administrator. Set the two addresses first. The rule works on a
network that Windows marks as public or private, but only for the Mac.

```powershell
$mac = "<address of the Mac>"
$laptop = "<Wi-Fi address of this computer>"
$wsl = (wsl hostname -I).Trim().Split(" ")[0]
foreach ($port in 2222, 43000, 43001) {
  netsh interface portproxy add v4tov4 listenaddress=$laptop listenport=$port connectaddress=$wsl connectport=$port
}
New-NetFirewallRule -DisplayName "MAF two-host test" -Direction Inbound -Action Allow -Protocol TCP -LocalPort 2222,43000,43001 -RemoteAddress $mac -Profile Any
```

The WSL address changes when WSL or Windows starts again. Then remove the forwards and add
them again.

## Check the path first

Some routers block traffic between two devices. On host A:

```sh
ssh -T -p 2222 <user>@host-b.test true </dev/null && echo reached
```

"No route to host" on a Mac can mean that macOS blocks the program that started Lima. Allow
that program in System Settings, Privacy & Security, Local Network.

On host B, while host A runs `python3 -m http.server 42000` in an empty directory:

```sh
curl --max-time 5 -sS -o /dev/null http://host-a.test:42000/ && echo reached
```

Stop that server before the test.

## Run

On host A:

```sh
. ../two-hosts.env
export MYCELIAL_SECOND_HOST_COMMAND="ssh -T -p 2222 <user>@host-b.test 'cd mycelial-maf && . ../two-hosts.env && exec .venv/bin/python -m tests.integration.checksum_owner'"
.venv/bin/python -m pytest tests/integration/test_two_hosts.py -q -s --tb=short --no-showlocals
```

The first run downloads the pinned images. Host B removes its containers and files when the
SSH connection closes. The failure of a step on host B shows its cause in the same window.
Do not publish that output: it can contain names and addresses of your computers.

## Close the ports

On Windows, in PowerShell as administrator:

```powershell
foreach ($port in 2222, 43000, 43001) {
  netsh interface portproxy delete v4tov4 listenaddress=$laptop listenport=$port
}
Remove-NetFirewallRule -DisplayName "MAF two-host test"
```

On the Mac, remove the `portForwards` rule and start the machine again. Then remove the filter:

```sh
sudo pfctl -a com.apple/maf-two-hosts -F rules
sudo pfctl -X <token>
```

## Develop on one kernel

`MYCELIAL_SECOND_HOST_SIMULATED=1` accepts two network namespaces with two Docker engines on
one kernel. The run prints `SIMULATED` and is not evidence for two hosts.
