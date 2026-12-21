package main

import (
	"bytes"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func quietOptions() *Options {
	o := NewOptions()
	o.Logger = log.New(&bytes.Buffer{}, "", 0)
	return o
}

func TestArrUInt32FlagsSet(t *testing.T) {
	var a arrUInt32Flags
	if err := a.Set("1,2,4294967295"); err != nil {
		t.Fatal(err)
	}
	if want := (arrUInt32Flags{1, 2, 4294967295}); !reflect.DeepEqual(a, want) {
		t.Errorf("parsed %v, want %v", a, want)
	}
	if err := a.Set("7"); err != nil {
		t.Fatal(err)
	}
	if len(a) != 4 || a[3] != 7 {
		t.Errorf("Set should append, got %v", a)
	}
}

func TestArrUInt32FlagsSetRejectsBadValues(t *testing.T) {
	for _, in := range []string{"x", "1,,2", "-1", "4294967296"} {
		var a arrUInt32Flags
		if err := a.Set(in); err == nil {
			t.Errorf("Set(%q) returned no error, got %v", in, a)
		}
	}
}

func TestArrUInt32FlagsString(t *testing.T) {
	var a arrUInt32Flags
	if got := a.String(); got != "SFlow Type string" {
		t.Errorf("String() = %q", got)
	}
}

func TestNewOptionsDefaults(t *testing.T) {
	o := NewOptions()
	checks := []struct {
		name      string
		got, want interface{}
	}{
		{"PIDFile", o.PIDFile, "/var/run/vflow.pid"},
		{"CPUCap", o.CPUCap, "100%"},
		{"DynWorkers", o.DynWorkers, true},
		{"StatsHTTPPort", o.StatsHTTPPort, "8081"},
		{"SFlowPort", o.SFlowPort, 6343},
		{"IPFIXPort", o.IPFIXPort, 4739},
		{"IPFIXTopic", o.IPFIXTopic, "vflow.ipfix"},
		{"NetflowV5Port", o.NetflowV5Port, 9996},
		{"NetflowV9Port", o.NetflowV9Port, 4729},
		{"MQName", o.MQName, "kafka"},
		{"MQConfigFile", o.MQConfigFile, "mq.conf"},
		{"VFlowConfigPath", o.VFlowConfigPath, "/etc/vflow"},
		{"Verbose", o.Verbose, false},
	}
	for _, c := range checks {
		if !reflect.DeepEqual(c.got, c.want) {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if o.Logger == nil {
		t.Error("Logger not set")
	}
}

func TestGetCPU(t *testing.T) {
	avail := runtime.NumCPU()
	cases := []struct {
		cap  string
		want int
	}{
		{"100%", avail},
		{"50%", int(float32(avail) * 0.5)},
		{"1%", int(float32(avail) * 0.01)},
		{"1", 1},
		{strings.Repeat("9", 3), avail}, // a huge count is clamped to the available CPUs
	}
	for _, c := range cases {
		o := quietOptions()
		o.CPUCap = c.cap
		if got := o.getCPU(); got != c.want {
			t.Errorf("getCPU(%q) = %d, want %d (avail %d)", c.cap, got, c.want, avail)
		}
	}
}

func TestGetEnvOverridesFields(t *testing.T) {
	t.Setenv("VFLOW_SFLOW_PORT", "7000")
	t.Setenv("VFLOW_SFLOW_ENABLED", "false")
	t.Setenv("VFLOW_IPFIX_TOPIC", "custom.topic")
	t.Setenv("VFLOW_CPU_CAP", "25%")

	o := quietOptions()
	o.getEnv()

	if o.SFlowPort != 7000 {
		t.Errorf("SFlowPort = %d, want 7000", o.SFlowPort)
	}
	if o.SFlowEnabled {
		t.Error("SFlowEnabled should be false")
	}
	if o.IPFIXTopic != "custom.topic" {
		t.Errorf("IPFIXTopic = %q", o.IPFIXTopic)
	}
	if o.CPUCap != "25%" {
		t.Errorf("CPUCap = %q", o.CPUCap)
	}
	if o.NetflowV5Port != 9996 {
		t.Errorf("unset variables must keep defaults, NetflowV5Port = %d", o.NetflowV5Port)
	}
}

func TestLoadCfgFromConfigFlag(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "vflow.conf")
	if err := os.WriteFile(cfg, []byte("sflow-port: 6000\nipfix-topic: from.file\nverbose: true\n"), 0644); err != nil {
		t.Fatal(err)
	}

	defer func(args []string) { os.Args = args }(os.Args)
	os.Args = []string{"vflow", "-config", cfg}

	o := quietOptions()
	o.loadCfg()

	if o.SFlowPort != 6000 || o.IPFIXTopic != "from.file" || !o.Verbose {
		t.Errorf("config not applied: port=%d topic=%q verbose=%v", o.SFlowPort, o.IPFIXTopic, o.Verbose)
	}
	if o.VFlowConfigPath != dir+"/" {
		t.Errorf("VFlowConfigPath = %q, want %q", o.VFlowConfigPath, dir+"/")
	}
}

func TestLoadCfgDefaultPathMissingFile(t *testing.T) {
	var buf bytes.Buffer
	defer func(args []string) { os.Args = args }(os.Args)
	os.Args = []string{"vflow"}

	o := NewOptions()
	o.VFlowConfigPath = t.TempDir()
	o.Logger = log.New(&buf, "", 0)
	o.SFlowPort = 1234
	o.loadCfg()

	if o.SFlowPort != 1234 {
		t.Errorf("missing file changed options: SFlowPort = %d", o.SFlowPort)
	}
	if buf.Len() == 0 {
		t.Error("missing config file should be logged")
	}
}

func TestLoadCfgBadYAML(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "vflow.conf")
	os.WriteFile(cfg, []byte("sflow-port: [unclosed"), 0644)

	var buf bytes.Buffer
	defer func(args []string) { os.Args = args }(os.Args)
	os.Args = []string{"vflow", "-config", cfg}

	o := NewOptions()
	o.Logger = log.New(&buf, "", 0)
	o.loadCfg()

	if buf.Len() == 0 {
		t.Error("YAML error should be logged")
	}
}

func TestVFlowPIDWriteAndIsRunning(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "vflow.pid")

	o := quietOptions()
	o.PIDFile = pidFile

	if o.vFlowIsRunning() {
		t.Fatal("no pid file should mean not running")
	}

	o.vFlowPIDWrite()
	b, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != itoa(os.Getpid()) {
		t.Errorf("pid file = %q, want our pid %d", b, os.Getpid())
	}
	if !o.vFlowIsRunning() {
		t.Error("pid file holding a live pid should mean running")
	}
}

func TestVFlowIsRunningStalePID(t *testing.T) {
	// find a pid that is not alive: start and reap a short process
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Skip("cannot run true:", err)
	}
	pidFile := filepath.Join(t.TempDir(), "vflow.pid")
	os.WriteFile(pidFile, []byte(itoa(cmd.Process.Pid)), 0644)

	o := quietOptions()
	o.PIDFile = pidFile
	if o.vFlowIsRunning() {
		t.Error("reaped pid should not count as running")
	}
}

func TestVFlowPIDWriteBadPath(t *testing.T) {
	var buf bytes.Buffer
	o := NewOptions()
	o.Logger = log.New(&buf, "", 0)
	o.PIDFile = filepath.Join(t.TempDir(), "no-such-dir", "vflow.pid")

	o.vFlowPIDWrite()

	if buf.Len() == 0 {
		t.Error("open failure should be logged")
	}
}

func TestPrintVersionDoesNotExitWhenNotRequested(t *testing.T) {
	o := quietOptions()
	o.printVersion()
}

func TestInitDefaultsVersion(t *testing.T) {
	if version == "" {
		t.Error("version should never be empty after init")
	}
}

func TestGetOptionsFullPath(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "vflow.pid")
	logFile := filepath.Join(dir, "vflow.log")

	defer func(args []string) { os.Args = args }(os.Args)
	os.Args = []string{
		"vflow",
		"-config", filepath.Join(dir, "missing.conf"),
		"-pid-file", pidFile,
		"-log-file", logFile,
		"-verbose",
		"-sflow-port", "7777",
		"-sflow-type-filter", "1,5",
		"-stats-enabled=false",
	}

	o := GetOptions()

	if !o.Verbose || o.SFlowPort != 7777 || o.PIDFile != pidFile || o.LogFile != logFile {
		t.Errorf("flags not applied: verbose=%v port=%d pid=%q log=%q", o.Verbose, o.SFlowPort, o.PIDFile, o.LogFile)
	}
	if !reflect.DeepEqual([]uint32(o.SFlowTypeFilter), []uint32{1, 5}) {
		t.Errorf("SFlowTypeFilter = %v, want [1 5]", o.SFlowTypeFilter)
	}
	if o.StatsEnabled {
		t.Error("-stats-enabled=false not applied")
	}
	b, err := os.ReadFile(pidFile)
	if err != nil || string(b) != itoa(os.Getpid()) {
		t.Errorf("pid file = %q (err %v), want our pid", b, err)
	}
}
