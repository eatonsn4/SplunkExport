package main

import (
 "errors"
 "flag"
 "fmt"
 "math"
 "os"
 "path/filepath"
 "strconv"
 "strings"
 "time"

 "gopkg.in/ini.v1"
)

// Config holds validated INI/CLI settings for one indexer process.
// IncludeWarm is false by default, so only cold buckets are eligible.
type Config struct {
 Splunk string
 IndexRoot string
 Indexes string
 IncludeWarm bool
 IncludeReplicas bool
 Stage string
 DB string
 Destination string
 Protocol string
 VerificationMode string
 RemoteHost string
 RemotePort int
 RemoteUser string
 RemotePassword string
 RemotePath string
 KnownHosts string
 ExportWorkers int
 GzipWorkers int
 TransferWorkers int
 Gzip bool
 KeepUncompressedAfterGzip bool
 KeepStagedFile bool
 Multiplier float64
 MinFreeGB float64
 RetrySeconds int
 MaxExporterRetries int
 RecheckFailuresOnResume bool
 DiscoverySeconds int
 Dashboard bool
 DashboardBind string
 DashboardPort int
 Fresh bool
 Sample bool
 SampleLocalOnly bool
 ExportTool string
}

func defaults() Config {
 return Config{Splunk:"splunk", Stage:"./staging", DB:"./splunkexport.sqlite", Destination:"./output", Protocol:"local", VerificationMode:"size",
 RemotePort:22,ExportWorkers:2,GzipWorkers:2,TransferWorkers:2,Multiplier:2.25,MinFreeGB:10,
 RetrySeconds:30,MaxExporterRetries:20,RecheckFailuresOnResume:true,DiscoverySeconds:60,DashboardBind:"127.0.0.1",DashboardPort:5050}
}
// loadConfig applies defaults, optional INI values, then CLI overrides;
// it validates worker counts, disk requirements, and remote credentials.
func loadConfig(args []string) (Config,error) {
 c:=defaults()
 configPath:=""
 for i,a:=range args {
  if a=="--config" && i+1<len(args) {configPath=args[i+1]}
  if strings.HasPrefix(a,"--config=") {configPath=strings.TrimPrefix(a,"--config=")}
 }
 if configPath!="" {
  cfg,e:=ini.Load(configPath);if e!=nil{return c,e}
  s:=cfg.Section("main")
  readString:=func(key string,p *string){if s.HasKey(key){*p=s.Key(key).String()}}
  readInt:=func(key string,p *int)error{if s.HasKey(key){v,e:=s.Key(key).Int();if e!=nil{return fmt.Errorf("%s: %w",key,e)};*p=v};return nil}
  readFloat:=func(key string,p *float64)error{if s.HasKey(key){v,e:=s.Key(key).Float64();if e!=nil{return fmt.Errorf("%s: %w",key,e)};*p=v};return nil}
  readBool:=func(key string,p *bool)error{if s.HasKey(key){v,e:=s.Key(key).Bool();if e!=nil{return fmt.Errorf("%s: %w",key,e)};*p=v};return nil}
  for _,x:=range []struct{k string;p *string}{{"splunk",&c.Splunk},{"index_root",&c.IndexRoot},{"indexes",&c.Indexes},{"stage",&c.Stage},{"db",&c.DB},{"destination",&c.Destination},{"protocol",&c.Protocol},{"verification_mode",&c.VerificationMode},{"remote_host",&c.RemoteHost},{"remote_user",&c.RemoteUser},{"remote_password",&c.RemotePassword},{"remote_path",&c.RemotePath},{"known_hosts",&c.KnownHosts},{"dashboard_bind",&c.DashboardBind},{"exporttool",&c.ExportTool}} {readString(x.k,x.p)}
  for _,x:=range []struct{k string;p *int}{{"remote_port",&c.RemotePort},{"export_workers",&c.ExportWorkers},{"gzip_workers",&c.GzipWorkers},{"transfer_workers",&c.TransferWorkers},{"retry_seconds",&c.RetrySeconds},{"max_exporter_retries",&c.MaxExporterRetries},{"discovery_seconds",&c.DiscoverySeconds},{"dashboard_port",&c.DashboardPort}} {if e:=readInt(x.k,x.p);e!=nil{return c,e}}
  for _,x:=range []struct{k string;p *float64}{{"min_free_gb",&c.MinFreeGB},{"export_space_multiplier",&c.Multiplier}} {if e:=readFloat(x.k,x.p);e!=nil{return c,e}}
  if ds:=cfg.Section("disk");ds.HasKey("export_space_multiplier"){v,e:=ds.Key("export_space_multiplier").Float64();if e!=nil{return c,e};c.Multiplier=v}
  // Read legacy names first and canonical names second. A new key wins if
  // both appear in an INI file; the old names remain backward compatible.
  for _,x:=range []struct{k string;p *bool}{
   {"keep_csv",&c.KeepUncompressedAfterGzip},
   {"keep_final",&c.KeepStagedFile},
   {"keep_uncompressed_after_gzip",&c.KeepUncompressedAfterGzip},
   {"keep_staged_file",&c.KeepStagedFile},
  }{if e:=readBool(x.k,x.p);e!=nil{return c,e}}
  for _,x:=range []struct{k string;p *bool}{{"include_warm",&c.IncludeWarm},{"include_replicas",&c.IncludeReplicas},{"gzip",&c.Gzip},{"dashboard",&c.Dashboard},{"fresh",&c.Fresh},{"sample",&c.Sample},{"sample_local_only",&c.SampleLocalOnly},{"recheck_failures_on_resume",&c.RecheckFailuresOnResume}} {if e:=readBool(x.k,x.p);e!=nil{return c,e}}
 }
 fs:=flag.NewFlagSet("splunkexport",flag.ContinueOnError)
 _=fs.String("config",configPath,"INI configuration file")
 fs.StringVar(&c.Splunk,"splunk",c.Splunk,"Splunk executable")
 fs.StringVar(&c.IndexRoot,"index-root",c.IndexRoot,"override index discovery with a root directory")
 fs.StringVar(&c.Indexes,"indexes",c.Indexes,"comma-separated index allowlist")
 fs.StringVar(&c.Stage,"stage",c.Stage,"local staging path")
 fs.StringVar(&c.DB,"db",c.DB,"SQLite state database path")
 fs.StringVar(&c.Destination,"destination",c.Destination,"local output root")
 fs.StringVar(&c.Protocol,"protocol",c.Protocol,"local, nfs, scp or sftp")
 fs.StringVar(&c.VerificationMode,"verification-mode",c.VerificationMode,"file verification: size (default) or sha256")
 fs.StringVar(&c.RemoteHost,"remote-host",c.RemoteHost,"remote host")
 fs.IntVar(&c.RemotePort,"remote-port",c.RemotePort,"SSH port")
 fs.StringVar(&c.RemoteUser,"remote-user",c.RemoteUser,"SSH username")
 fs.StringVar(&c.RemotePassword,"remote-password",c.RemotePassword,"SSH password (prefer secured INI)")
 fs.StringVar(&c.RemotePath,"remote-path",c.RemotePath,"remote destination root")
 fs.StringVar(&c.KnownHosts,"known-hosts",c.KnownHosts,"SSH known_hosts path")
 fs.IntVar(&c.ExportWorkers,"export-workers",c.ExportWorkers,"export workers")
 fs.IntVar(&c.GzipWorkers,"gzip-workers",c.GzipWorkers,"gzip workers")
 fs.IntVar(&c.TransferWorkers,"transfer-workers",c.TransferWorkers,"transfer workers")
 fs.BoolVar(&c.IncludeWarm,"include-warm",c.IncludeWarm,"include closed warm buckets; default cold only")
 fs.BoolVar(&c.IncludeReplicas,"include-replicas",c.IncludeReplicas,"include rb_* replica buckets (requires cluster-wide deduplication)")
 fs.BoolVar(&c.Gzip,"gzip",c.Gzip,"compress CSV before delivery")
 fs.BoolVar(&c.KeepUncompressedAfterGzip,"keep-uncompressed-after-gzip",c.KeepUncompressedAfterGzip,"retain original uncompressed CSV after gzip")
 fs.BoolVar(&c.KeepStagedFile,"keep-staged-file",c.KeepStagedFile,"retain the staged transfer artifact after delivery")
 // Deprecated CLI aliases share the same variables. If both are supplied,
 // command-line flags are applied in their original left-to-right order.
 fs.BoolVar(&c.KeepUncompressedAfterGzip,"keep-csv",c.KeepUncompressedAfterGzip,"deprecated alias for --keep-uncompressed-after-gzip")
 fs.BoolVar(&c.KeepStagedFile,"keep-final",c.KeepStagedFile,"deprecated alias for --keep-staged-file")
 fs.Float64Var(&c.Multiplier,"export-space-multiplier",c.Multiplier,"export stage disk multiplier")
 fs.Float64Var(&c.MinFreeGB,"min-free-gb",c.MinFreeGB,"minimum free staging space in GiB")
 fs.IntVar(&c.RetrySeconds,"retry-seconds",c.RetrySeconds,"free-space retry interval")
 fs.IntVar(&c.MaxExporterRetries,"max-exporter-retries",c.MaxExporterRetries,"maximum retries after initial exporttool command failure")
 fs.BoolVar(&c.RecheckFailuresOnResume,"recheck-failures-on-resume",c.RecheckFailuresOnResume,"recheck no-events skips/failures on restart (other failures always rechecked)")
 fs.IntVar(&c.DiscoverySeconds,"discovery-seconds",c.DiscoverySeconds,"periodic new-bucket scan interval (0 disables)")
 fs.BoolVar(&c.Dashboard,"dashboard",c.Dashboard,"enable read-only HTTP dashboard")
 fs.StringVar(&c.DashboardBind,"dashboard-bind",c.DashboardBind,"dashboard listen address")
 fs.IntVar(&c.DashboardPort,"dashboard-port",c.DashboardPort,"dashboard HTTP port")
 fs.BoolVar(&c.Fresh,"fresh",c.Fresh,"reset SQLite state; preserve output files")
 fs.BoolVar(&c.Sample,"sample",c.Sample,"sample CSV and validate configured delivery without migration state")
 fs.BoolVar(&c.SampleLocalOnly,"sample-local-only",c.SampleLocalOnly,"stage sample locally without delivery (implies --sample)")
 fs.StringVar(&c.ExportTool,"exporttool",c.ExportTool,"explicit exporttool executable for testing")
 if e:=fs.Parse(args);e!=nil{return c,e}
 if c.ExportWorkers<1||c.GzipWorkers<1||c.TransferWorkers<1{return c,errors.New("worker counts must be positive")}
 if math.IsNaN(c.Multiplier)||math.IsInf(c.Multiplier,0)||c.Multiplier<=0{return c,errors.New("export multiplier must be finite and positive")}
 if math.IsNaN(c.MinFreeGB)||math.IsInf(c.MinFreeGB,0)||c.MinFreeGB<0{return c,errors.New("minimum free space must be nonnegative")}
 if c.RetrySeconds<1{return c,errors.New("retry seconds must be positive")}
 if c.MaxExporterRetries<0{return c,errors.New("max exporter retries must be nonnegative")}
 if c.DiscoverySeconds<0{return c,errors.New("discovery seconds must be nonnegative")}
 if c.SampleLocalOnly{c.Sample=true}
 if c.Fresh&&c.Sample{return c,errors.New("fresh and sample must not be combined")}
 c.Protocol=strings.ToLower(c.Protocol)
 c.VerificationMode=strings.ToLower(strings.TrimSpace(c.VerificationMode))
 if c.VerificationMode!="size"&&c.VerificationMode!="sha256"{return c,fmt.Errorf("verification_mode must be size or sha256, got %q",c.VerificationMode)}
 if c.Protocol!="local"&&c.Protocol!="nfs"&&c.Protocol!="scp"&&c.Protocol!="sftp"{return c,errors.New("protocol must be local, nfs, scp, or sftp")}
 if c.Protocol!="local"&&c.Protocol!="nfs"&&(c.RemoteHost==""||c.RemoteUser==""||c.RemotePassword==""||c.RemotePath==""||c.KnownHosts==""){return c,errors.New("remote transfer needs host, username, password, path and known-hosts")}
 if c.DashboardPort<1||c.DashboardPort>65535{return c,errors.New("invalid dashboard port")}
 for _,p:=range []*string{&c.Stage,&c.DB,&c.Destination} {a,e:=filepath.Abs(*p);if e!=nil{return c,e};*p=a}
 if c.Protocol=="local"&&c.Gzip&&c.KeepStagedFile { /* local destination is always retained */ }
 return c,nil
}
func (c Config) minBytes() uint64 { return uint64(c.MinFreeGB*float64(uint64(1)<<30)) }
func (c Config) interval() time.Duration {return time.Duration(c.RetrySeconds)*time.Second}
var _=os.ErrNotExist
var _=strconv.Itoa
