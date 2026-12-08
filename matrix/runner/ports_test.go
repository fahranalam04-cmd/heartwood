package main

import "testing"

// Every port the runner listens on is outside the ephemeral ranges (Linux
// 32768-60999 by default, Windows 49152-65535), where the kernel may give the same
// port to an outgoing connection, and no two coincide.
func TestFixedPortsOutsideEphemeralRange(t *testing.T) {
	ports := map[string]int{
		"kafkaClientPort": kafkaClientPort, "kafkaCtrlPort": kafkaCtrlPort, "kafkaInternalPort": kafkaInternalPort,
		"kafkaRefPort": kafkaRefPort, "proxyPort": proxyPort, "heartwoodPort": heartwoodPort, "heartwoodProxy": heartwoodProxy,
		"benchKafkaPort": benchKafkaPort, "benchKafkaCtrlPort": benchKafkaCtrlPort, "benchHeartwoodPort": benchHeartwoodPort,
	}
	for i := 0; i < clusterNodes; i++ {
		ports["hwCluster client "+string(rune('1'+i))] = hwClusterPort + i
		ports["hwCluster peer "+string(rune('1'+i))] = hwClusterPort + 10 + i
		ports["kafkaCluster broker "+string(rune('1'+i))] = kafkaClusterPort + i
		ports["kafkaCluster controller "+string(rune('1'+i))] = kafkaClusterPort + 10 + i
	}
	seen := map[int]string{}
	for name, p := range ports {
		if p < 1024 || p >= 32768 {
			t.Errorf("%s = %d: not in 1024..32767", name, p)
		}
		if other, dup := seen[p]; dup {
			t.Errorf("%s and %s are both %d", name, other, p)
		}
		seen[p] = name
	}
}
