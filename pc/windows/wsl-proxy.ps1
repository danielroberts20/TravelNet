# Forwards the PC's ports to WSL (NAT networking gives WSL a new address on each boot). Run at logon by the
# "WSL SSH" scheduled task. 11434 (Ollama) is no longer forwarded: Ollama is reached only through the wrapper.
$wslIp = (wsl hostname -I).Trim().Split(" ")[0]

netsh interface portproxy delete v4tov4 listenport=11434 listenaddress=0.0.0.0 2>$null | Out-Null

foreach ($port in 2222, 8100, 5000) {
    netsh interface portproxy delete v4tov4 listenport=$port listenaddress=0.0.0.0 | Out-Null
    netsh interface portproxy add v4tov4 listenport=$port listenaddress=0.0.0.0 connectport=$port connectaddress=$wslIp | Out-Null
}
