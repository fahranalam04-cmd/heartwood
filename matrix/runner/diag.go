package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"sort"
	"strings"
)

// Start-up diagnostics. When a broker process dies before it opens its port, the
// error the runner prints must say why without anyone having to fetch the run
// directory (CI does not keep it unless the job uploads it): so the error carries
// the end of every log the process writes, and on Linux the sockets that sit on
// the ports it wanted.

const (
	startupTailLines = 40
	startupTailBytes = 16 << 10
)

// logTail returns at most the last n lines of the file at path, read from no more
// than its last maxBytes.
func logTail(path string, n int, maxBytes int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", err
	}
	from := st.Size() - maxBytes
	if from < 0 {
		from = 0
	}
	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return "", err
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return "", err
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\r\n"), "\n")
	if from > 0 && len(lines) > 1 {
		lines = lines[1:] // the first line was cut by the byte limit
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n"), nil
}

var startupProblem = regexp.MustCompile(`ERROR|FATAL|Caused by|Exception|already in use`)

// logMatches returns the last n lines matching re among the file's last maxBytes.
func logMatches(path string, re *regexp.Regexp, n int, maxBytes int64) string {
	all, err := logTail(path, 1<<30, maxBytes)
	if err != nil {
		return ""
	}
	var hits []string
	for _, line := range strings.Split(all, "\n") {
		if re.MatchString(line) {
			if len(line) > 400 {
				line = line[:400] + "..."
			}
			hits = append(hits, line)
		}
	}
	if len(hits) > n {
		hits = hits[len(hits)-n:]
	}
	return strings.Join(hits, "\n")
}

// startupDiag describes a process that failed to start: the tail of each of its
// logs and who holds its ports.
func startupDiag(p *proc) string {
	if p == nil {
		return ""
	}
	var b strings.Builder
	for _, path := range p.logs {
		t, err := logTail(path, startupTailLines, startupTailBytes)
		switch {
		case err != nil:
			fmt.Fprintf(&b, "\n---- %s: %v", path, err)
		case strings.TrimSpace(t) == "":
			fmt.Fprintf(&b, "\n---- %s: empty", path)
		default:
			fmt.Fprintf(&b, "\n---- last %d lines of %s:\n%s", startupTailLines, path, t)
			// A JVM's last lines are often its shutdown, not the reason for it.
			if m := logMatches(path, startupProblem, 20, 1<<20); m != "" {
				fmt.Fprintf(&b, "\n---- error lines in %s (the last 20 at most):\n%s", path, m)
			}
		}
	}
	b.WriteString(portHolders(p.ports...))
	return b.String()
}

// checkPortsFree fails, naming the port, if any address cannot be listened on
// right now. It runs once before a broker is first started, so that a port taken
// by something else is reported as that rather than as a broker that "exited
// during start-up". It is not retried: a port that is busy is a finding.
func checkPortsFree(addrs ...string) error {
	for _, a := range addrs {
		ln, err := net.Listen("tcp", a)
		if err != nil {
			return fmt.Errorf("port %s is in use before the broker was started: %v%s", a, err, portHolders(a))
		}
		ln.Close()
	}
	return nil
}

// portHolders lists, on Linux, the TCP sockets whose local port is one of the
// addresses' ports (from ss; processes are named only when they are ours). Any
// socket there, a listener, a connection or one in TIME_WAIT, can stop a listener
// from binding. Elsewhere it returns "".
func portHolders(addrs ...string) string {
	if runtime.GOOS != "linux" || len(addrs) == 0 {
		return ""
	}
	want := map[string]bool{}
	for _, a := range addrs {
		if _, port, err := net.SplitHostPort(a); err == nil {
			want[port] = true
		}
	}
	out, err := exec.Command("ss", "-Htanp").Output()
	if err != nil {
		return fmt.Sprintf("\n---- ss -Htanp: %v", err)
	}
	var hits []string
	for _, line := range strings.Split(string(out), "\n") {
		f := strings.Fields(line)
		if len(f) < 5 {
			continue
		}
		local := f[3]
		if i := strings.LastIndexByte(local, ':'); i >= 0 && want[local[i+1:]] {
			hits = append(hits, line)
		}
	}
	var ports []string
	for p := range want {
		ports = append(ports, p)
	}
	sort.Strings(ports)
	if len(hits) == 0 {
		return fmt.Sprintf("\n---- no TCP socket on port(s) %s now (ss -Htanp)", strings.Join(ports, ","))
	}
	return fmt.Sprintf("\n---- TCP sockets on port(s) %s now (ss -Htanp):\n%s", strings.Join(ports, ","), strings.Join(hits, "\n"))
}
