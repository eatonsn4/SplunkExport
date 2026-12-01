package main

import (
 "bytes"
 "context"
 "errors"
 "os"
 "runtime"
 "path/filepath"
 "strings"
 "testing"
)

func createTransferFixture(t *testing.T)(string,string,[]byte){
 t.Helper()
 dir:=t.TempDir()
 src:=filepath.Join(dir,"staging","artifact.csv")
 target:=filepath.Join(dir,"mounted","host","index","bucket","artifact.csv")
 data:=bytes.Repeat([]byte("line with transfer integrity metadata,0123456789\n"),4096)
 if err:=os.MkdirAll(filepath.Dir(src),0750);err!=nil{t.Fatal(err)}
 if err:=os.WriteFile(src,data,0600);err!=nil{t.Fatal(err)}
 return src,target,data
}

func assertTransferred(t *testing.T,src,target string){
 t.Helper()
 same,err:=sameFileSHA256(src,target)
 if err!=nil||!same{t.Fatalf("unverified destination: match=%v err=%v",same,err)}
 if _,err=os.Stat(target+".part");!errors.Is(err,os.ErrNotExist){t.Fatalf("partial was not removed: %v",err)}
}

func TestVerifiedCopyNewAndNoClobber(t *testing.T){
 src,target,_:=createTransferFixture(t)
 if err:=copyVerified(context.Background(),src,target,nil);err!=nil{t.Fatal(err)}
 assertTransferred(t,src,target)
 if err:=copyVerified(context.Background(),src,target,nil);!errors.Is(err,errDestinationExists){t.Fatalf("expected final collision: %v",err)}
 // A second attempt must neither overwrite a final nor create a partial.
 if _,err:=os.Stat(target+".part");!errors.Is(err,os.ErrNotExist){t.Fatalf("unexpected partial %v",err)}
}

func TestVerifiedCopyResumeValidPartial(t *testing.T){
 src,target,data:=createTransferFixture(t)
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 n:=len(data)/2
 if err:=os.WriteFile(target+".part",data[:n],0600);err!=nil{t.Fatal(err)}
 if err:=copyVerified(context.Background(),src,target,nil);err!=nil{t.Fatal(err)}
 assertTransferred(t,src,target)
}

func TestVerifiedCopyRestartCorruptAndOversizedPartial(t *testing.T){
 for _,tc:=range []struct{name string;initial func([]byte)[]byte}{
  {"corrupted-prefix",func(b []byte)[]byte{p:=append([]byte(nil),b[:len(b)/2]...);p[10]^=0xFF;return p}},
  {"oversized",func(b []byte)[]byte{return append(append([]byte(nil),b...),[]byte("oversized")...)}},
 }{
  t.Run(tc.name,func(t *testing.T){
   src,target,data:=createTransferFixture(t)
   if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
   if err:=os.WriteFile(target+".part",tc.initial(data),0600);err!=nil{t.Fatal(err)}
   if err:=copyVerified(context.Background(),src,target,nil);err!=nil{t.Fatal(err)}
   assertTransferred(t,src,target)
  })
 }
}

func TestVerifiedCopyInterruptedBeforePublishAndResume(t *testing.T){
 src,target,_:=createTransferFixture(t)
 checks:=0
 guard:=func()error{checks++;if checks==2{return errors.New("NFS mount disconnected")};return nil}
 err:=copyVerified(context.Background(),src,target,guard)
 if err==nil||!strings.Contains(err.Error(),"disconnected"){t.Fatalf("expected mount failure, got %v",err)}
 if _,err=os.Stat(target);!errors.Is(err,os.ErrNotExist){t.Fatalf("incomplete file published: %v",err)}
 if _,err=os.Stat(target+".part");err!=nil{t.Fatalf("recoverable partial not retained: %v",err)}
 if err=copyVerified(context.Background(),src,target,nil);err!=nil{t.Fatal(err)}
 assertTransferred(t,src,target)
}

func TestVerifiedCopyCancelledLeavesPartial(t *testing.T){
 src,target,_:=createTransferFixture(t)
 ctx,cancel:=context.WithCancel(context.Background())
 checks:=0
 guard:=func()error{checks++;if checks==2{cancel()};return nil}
 err:=copyVerified(ctx,src,target,guard)
 if !errors.Is(err,context.Canceled){t.Fatalf("expected canceled: %v",err)}
 if _,err=os.Stat(target);!errors.Is(err,os.ErrNotExist){t.Fatalf("published cancelled transfer: %v",err)}
 if err=copyVerified(context.Background(),src,target,nil);err!=nil{t.Fatal(err)}
 assertTransferred(t,src,target)
}

func TestVerifiedCopyRejectsTargetAndPartialSymlinks(t *testing.T){
 src,target,_:=createTransferFixture(t)
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 for _,suffix:=range []string{"",".part"}{
  link:=target+suffix
  if err:=os.Symlink(src,link);err!=nil{
   t.Skipf("symlinks require privileges on this OS: %v",err)
  }
  err:=copyVerified(context.Background(),src,target,nil)
  if err==nil{t.Fatalf("accepted symlink %s",link)}
  if err:=os.Remove(link);err!=nil{t.Fatal(err)}
 }
}

func TestVerifiedCopyPublicationRaceDoesNotOverwrite(t *testing.T){
 src,target,data:=createTransferFixture(t)
 calls:=0
 guard:=func()error{
  calls++
  if calls==2{return os.WriteFile(target,[]byte("a different, concurrent destination"),0600)}
  return nil
 }
 err:=copyVerified(context.Background(),src,target,guard)
 if !errors.Is(err,errDestinationExists){t.Fatalf("expected exclusive publication collision: %v",err)}
 got,err:=os.ReadFile(target);if err!=nil{t.Fatal(err)}
 if !bytes.Equal(got,[]byte("a different, concurrent destination")){t.Fatal("existing final was overwritten")}
 if bytes.Equal(got,data){t.Fatal("race did not create an independent destination")}
}

func TestVerifiedCopyRejectsReplacedPartialDuringVerification(t *testing.T){
 src,target,data:=createTransferFixture(t)
 calls:=0
 guard:=func()error{
  calls++
  if calls!=2{return nil}
  partial:=target+".part"
  if err:=os.Rename(partial,partial+".moved");err!=nil{return err}
  return os.WriteFile(partial,data,0600)
 }
 err:=copyVerified(context.Background(),src,target,guard)
 if err==nil{t.Fatal("replaced partial accepted")}
 // Windows can refuse to rename an open file outright, which is also a
 // safe failure. Unix permits rename but must reject the replaced inode.
 if runtime.GOOS!="windows"&&!strings.Contains(err.Error(),"partial transfer path changed"){t.Fatalf("unexpected inode error: %v",err)}
 if _,err=os.Stat(target);!errors.Is(err,os.ErrNotExist){t.Fatalf("published replaced partial: %v",err)}
}

// Standard publication must use an ordinary copy rather than making the
// target another hard-link name for the retained temporary file.
func TestVerifiedCopyPublicationDoesNotHardLink(t *testing.T){
 src,target,_:=createTransferFixture(t)
 if err:=copyVerified(context.Background(),src,target,nil);err!=nil{t.Fatal(err)}
 srcStat,err:=os.Stat(src);if err!=nil{t.Fatal(err)}
 dstStat,err:=os.Stat(target);if err!=nil{t.Fatal(err)}
 if os.SameFile(srcStat,dstStat){t.Fatal("destination is not a separate copied file")}
}

func TestVerifiedCopyRenamesVerifiedPartialWithoutSecondCopy(t *testing.T){
 src,target,_:=createTransferFixture(t)
 var partInfo os.FileInfo
 calls:=0
 guard:=func()error{
  calls++
  if calls==2{
   var err error
   partInfo,err=os.Stat(target+".part")
   return err
  }
  return nil
 }
 if err:=copyVerified(context.Background(),src,target,guard);err!=nil{t.Fatal(err)}
 if partInfo==nil{t.Fatal("partial was not observed before publication")}
 finalInfo,err:=os.Stat(target);if err!=nil{t.Fatal(err)}
 // Windows may report different file identities for metadata snapshots across
 // an in-place rename. The implementation independently checks identity from
 // the open file handle; validate the copied bytes on all platforms.
 if runtime.GOOS!="windows"&&!os.SameFile(partInfo,finalInfo){t.Fatal("final is not the verified temporary file renamed in place")}
 assertTransferred(t,src,target)
}
// Leftover directory markers from older binaries must not block partial
// recovery or be deleted implicitly by a transfer.
func TestVerifiedCopyIgnoresLegacyDestinationLock(t *testing.T){
 src,target,data:=createTransferFixture(t)
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 lock:=target+".splunkexport-lock"
 if err:=os.Mkdir(lock,0700);err!=nil{t.Fatal(err)}
 if err:=os.WriteFile(target+".part",data[:len(data)/2],0600);err!=nil{t.Fatal(err)}
 if err:=copyVerified(context.Background(),src,target,nil);err!=nil{t.Fatal(err)}
 assertTransferred(t,src,target)
 if _,err:=os.Stat(lock);err!=nil{t.Fatalf("legacy lock directory unexpectedly modified: %v",err)}
}
