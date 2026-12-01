package main

import (
 "os"
 "path/filepath"
 "testing"
)

func retentionConfigFile(t *testing.T, body string) string {
 t.Helper()
 p:=filepath.Join(t.TempDir(),"config.ini")
 if err:=os.WriteFile(p,[]byte("[main]\n"+body),0600);err!=nil{t.Fatal(err)}
 return p
}

func TestRetentionDefaultsAndLegacyINI(t *testing.T) {
 c,err:=loadConfig(nil);if err!=nil{t.Fatal(err)}
 if c.KeepUncompressedAfterGzip||c.KeepStagedFile{t.Fatal("retention defaults must remain false")}
 path:=retentionConfigFile(t,"keep_csv = true\nkeep_final = true\n")
 c,err=loadConfig([]string{"--config",path});if err!=nil{t.Fatal(err)}
 if !c.KeepUncompressedAfterGzip||!c.KeepStagedFile{t.Fatal("legacy INI keys were not respected")}
}

func TestRetentionCanonicalINIOverridesLegacy(t *testing.T) {
 path:=retentionConfigFile(t,"keep_csv = true\nkeep_final = true\nkeep_uncompressed_after_gzip = false\nkeep_staged_file = false\n")
 c,err:=loadConfig([]string{"--config",path});if err!=nil{t.Fatal(err)}
 if c.KeepUncompressedAfterGzip||c.KeepStagedFile{t.Fatal("canonical INI keys should take precedence")}
 path=retentionConfigFile(t,"keep_csv = false\nkeep_final = false\nkeep_uncompressed_after_gzip = true\nkeep_staged_file = true\n")
 c,err=loadConfig([]string{"--config",path});if err!=nil{t.Fatal(err)}
 if !c.KeepUncompressedAfterGzip||!c.KeepStagedFile{t.Fatal("canonical INI true values were not respected")}
}

func TestRetentionCLICompatibilityAndPrecedence(t *testing.T) {
 tests:=[]struct {
  name string
  args []string
  wantCSV, wantStage bool
 }{
  {"legacy true",[]string{"--keep-csv","--keep-final"},true,true},
  {"canonical true",[]string{"--keep-uncompressed-after-gzip","--keep-staged-file"},true,true},
  {"new flags override INI",[]string{"--keep-uncompressed-after-gzip=false","--keep-staged-file=false"},false,false},
  {"canonical last wins",[]string{"--keep-csv=true","--keep-uncompressed-after-gzip=false","--keep-final=true","--keep-staged-file=false"},false,false},
  {"legacy last wins",[]string{"--keep-uncompressed-after-gzip=false","--keep-csv=true","--keep-staged-file=false","--keep-final=true"},true,true},
 }
 for _,tt:=range tests{t.Run(tt.name,func(t *testing.T){
  args:=append([]string{"--config",retentionConfigFile(t,"keep_csv = true\nkeep_final = true\n")},tt.args...)
  c,err:=loadConfig(args);if err!=nil{t.Fatal(err)}
  if c.KeepUncompressedAfterGzip!=tt.wantCSV||c.KeepStagedFile!=tt.wantStage{
   t.Fatalf("got keep_uncompressed_after_gzip=%t keep_staged_file=%t",c.KeepUncompressedAfterGzip,c.KeepStagedFile)
  }
 })}
}

func TestRetentionINIInvalidBooleanFails(t *testing.T){
 path:=retentionConfigFile(t,"keep_staged_file = not-a-bool\n")
 if _,err:=loadConfig([]string{"--config",path});err==nil{t.Fatal("invalid new boolean was accepted")}
 path=retentionConfigFile(t,"keep_csv = not-a-bool\n")
 if _,err:=loadConfig([]string{"--config",path});err==nil{t.Fatal("invalid legacy boolean was accepted")}
}
