package main

import (
 "os"
 "path/filepath"
 "runtime"
 "strings"
 "testing"
)

func TestNFSMountpointDetection(t *testing.T){
 info := strings.Join([]string{
  "31 1 0:20 / / rw - ext4 /dev/vda1 rw",
  "32 31 0:22 / /mnt/export rw - nfs4 server:/exports rw",
  "33 32 0:23 / /mnt/export/private rw - tmpfs tmpfs rw",
 }, "\n")
 for _,tc:=range []struct{path string;want bool}{
  {"/mnt/export",true},
  {"/mnt/export/hostname/index/bucket",true},
  {"/mnt/export/private",false},
  {"/mnt/export/private/file.csv",false},
  {"/mnt/exported",false},
  {"/home/export",false},
 }{
  if got:=pathWithinNFSMount(info,tc.path);got!=tc.want{t.Errorf("%s: got %v want %v",tc.path,got,tc.want)}
 }
}

func TestNFSRequiresExistingMountedShare(t *testing.T){
 root:=t.TempDir()
 c:=defaults();c.Protocol="nfs";c.Destination=root
 if err:=requireNFSMount(root);err==nil{t.Fatal("missing NFS sentinel accepted")}
 if err:=os.WriteFile(filepath.Join(root,nfsMarker),[]byte("NFS share ready\n"),0600);err!=nil{t.Fatal(err)}
 if runtime.GOOS=="linux" {
  if err:=requireNFSMount(root);err==nil{t.Fatal("local directory with sentinel accepted as NFS")}
 }else if err:=requireNFSMount(root);err!=nil{t.Fatal(err)}
 if _,err:=deliveryFree(c);runtime.GOOS=="linux"&&err==nil{t.Fatal("capacity query bypassed NFS guard")}
}

func TestNFSConfigAndOtherProtocols(t *testing.T){
 root:=t.TempDir()
 c,err:=loadConfig([]string{"--protocol=nfs","--destination",root})
 if err!=nil{t.Fatal(err)}
 if c.Protocol!="nfs"{t.Fatalf("protocol=%q",c.Protocol)}
 for _,protocol:=range []string{"local","scp","sftp"}{
  if protocol=="local"{
   if _,err:=loadConfig([]string{"--protocol",protocol});err!=nil{t.Fatal(err)}
  }else{
   args:=[]string{"--protocol",protocol,"--remote-host","example.invalid","--remote-user","u","--remote-password","p","--remote-path","/test","--known-hosts","/test/hosts"}
   if _,err:=loadConfig(args);err!=nil{t.Fatalf("%s: %v",protocol,err)}
  }
 }
}
