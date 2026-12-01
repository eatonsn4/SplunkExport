package main

import (
 "context"
 "crypto/sha256"
 "errors"
 "fmt"
 "io"
 "log"
 "os"
 "path/filepath"
)

// errDestinationExists indicates a separately published final path. Only this
// error may be reconciled against the source in the SQLite transfer handler.
var errDestinationExists = errors.New("destination already exists")

// copyVerified delivers a staged artifact via a filesystem mount (local or NFS).
// The stable .part file is retained after interruption for validated resumption.
// No final path is published until the complete temporary file passes SHA-256.
// Final publication uses same-filesystem rename after SHA-256 validation, without links.
type verifiedCopyResult struct {
 Mode string
 SHA256 [32]byte
 Bytes int64
 SourceInfo os.FileInfo
 FinalInfo os.FileInfo
}

// copyVerified preserves the simple error-only API for callers/tests.
func copyVerified(ctx context.Context, source, target string, guard func() error) error {
 _,err:=copyVerifiedWithResult(ctx,source,target,guard)
 return err
}

func copyVerifiedWithResult(ctx context.Context, source, target string, guard func() error) (verifiedCopyResult,error) {
 var result verifiedCopyResult
 if err:=ctx.Err();err!=nil{return result,err}
 if guard!=nil{if err:=guard();err!=nil{return result,err}}
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{return result,err}
 // A directory lock serializes cooperating SplunkExport processes across
 // peers that share this destination. It cannot stop an external writer that
 // ignores the lock; rename does not provide cross-platform NOREPLACE.
 lock:=target+".splunkexport-lock"
 if err:=os.Mkdir(lock,0700);err!=nil{
  if errors.Is(err,os.ErrExist){return result,fmt.Errorf("destination locked by another transfer: %s",target)}
  return result,fmt.Errorf("create destination transfer lock %s: %w",lock,err)
 }
 defer func(){if err:=os.Remove(lock);err!=nil{log.Printf("remove transfer lock %s: %v",lock,err)}}()
 if _,err:=os.Lstat(target);err==nil{return result,fmt.Errorf("%w: %s",errDestinationExists,target)
 }else if !errors.Is(err,os.ErrNotExist){return result,err}

 src,err:=os.Open(source);if err!=nil{return result,err};defer src.Close()
 srcInfo,err:=src.Stat();if err!=nil{return result,err}
 if !srcInfo.Mode().IsRegular(){return result,fmt.Errorf("transfer source is not a regular file: %s",source)}

 tmp:=target+".part"
 if info,err:=os.Lstat(tmp);err==nil {
  if !info.Mode().IsRegular(){return result,fmt.Errorf("partial transfer is not a regular file: %s",tmp)}
 }else if !errors.Is(err,os.ErrNotExist){return result,err}
 dst,err:=os.OpenFile(tmp,os.O_RDWR|os.O_CREATE,0600)
 if err!=nil{return result,err}
 defer dst.Close()
 partInfo,err:=dst.Stat();if err!=nil{return result,err}
 if !partInfo.Mode().IsRegular(){return result,fmt.Errorf("partial transfer is not a regular file: %s",tmp)}
 if err=verifyOpenPartial(tmp,partInfo);err!=nil{return result,err}

 // Validate every byte of an existing partial prefix against the source.
 // A corrupt, oversized, or stale partial is restarted from byte zero;
 // never append data to an unverified partial.
 prefix:=partInfo.Size()
 h:=sha256.New()
 if prefix>srcInfo.Size(){
  log.Printf("discarding oversized partial transfer %s (%d > %d)",tmp,prefix,srcInfo.Size())
  prefix=0
 }
 if prefix>0{
  partHash:=sha256.New()
  srcHash:=sha256.New()
  if _,err=io.CopyN(io.MultiWriter(srcHash,h),&contextReader{ctx:ctx,r:src},prefix);err!=nil{return result,fmt.Errorf("read source prefix: %w",err)}
  if _,err=dst.Seek(0,io.SeekStart);err!=nil{return result,err}
  if _,err=io.CopyN(partHash,&contextReader{ctx:ctx,r:dst},prefix);err!=nil{return result,fmt.Errorf("read partial prefix: %w",err)}
  if !equalDigest(srcHash.Sum(nil),partHash.Sum(nil)){
   log.Printf("discarding corrupt or stale partial transfer %s",tmp)
   prefix=0
   h.Reset()
  }
 }
 if prefix==0{
  if err=dst.Truncate(0);err!=nil{return result,err}
  if _,err=src.Seek(0,io.SeekStart);err!=nil{return result,err}
 }
 if _,err=dst.Seek(prefix,io.SeekStart);err!=nil{return result,err}
 if _,err=src.Seek(prefix,io.SeekStart);err!=nil{return result,err}
 written,err:=io.Copy(io.MultiWriter(dst,h),&contextReader{ctx:ctx,r:src})
 if err!=nil{return result,fmt.Errorf("transfer interrupted at byte %d: %w",prefix+written,err)}
 if err=ctx.Err();err!=nil{return result,err}
 if prefix+written!=srcInfo.Size(){return result,fmt.Errorf("source size changed during transfer (%d != %d)",prefix+written,srcInfo.Size())}
 if err=dst.Sync();err!=nil{return result,fmt.Errorf("sync partial transfer: %w",err)}

 // Check the full remote copy once; source bytes were already hashed as they\n // were streamed into the .part file. Recheck source identity and metadata\n // instead of reading all source bytes again.
 expected:=h.Sum(nil)
 tempHash,err:=hashFileContext(ctx,tmp);if err!=nil{return result,fmt.Errorf("hash partial destination: %w",err)}
 if !equalDigest(expected,tempHash[:]){
  return result,fmt.Errorf("SHA-256 verification failed, refusing publication: %s",tmp)
 }
 if guard!=nil{if err=guard();err!=nil{return result,err}}
 if err=ctx.Err();err!=nil{return result,err}
 if err=verifySourceUnchanged(src,source,srcInfo);err!=nil{return result,err}
 if err=verifyOpenPartial(tmp,partInfo);err!=nil{return result,err}

 // A same-filesystem rename changes the directory entry, not the data;
 // this avoids a second full NFS write. The lock serializes cooperating
 // exporters. Recheck final existence immediately before rename so a file
 // created during verification is never knowingly overwritten.
 if err=dst.Close();err!=nil{return result,fmt.Errorf("close verified partial: %w",err)}
 if _,err=os.Lstat(target);err==nil{return result,fmt.Errorf("%w: %s",errDestinationExists,target)
 }else if !errors.Is(err,os.ErrNotExist){return result,err}
 if err=os.Rename(tmp,target);err!=nil{return result,fmt.Errorf("rename verified partial to final destination: %w",err)}
 // On failure after publication, retain final for explicit checksum
 // reconciliation. Do not delete the final name and risk data loss.
 if guard!=nil{if err=guard();err!=nil{return result,err}}
 if err=ctx.Err();err!=nil{return result,err}
 if err=verifySourceUnchanged(src,source,srcInfo);err!=nil{return result,err}
 finalInfo,err:=os.Lstat(target);if err!=nil{return result,err}
 if !finalInfo.Mode().IsRegular()||!os.SameFile(partInfo,finalInfo)||finalInfo.Size()!=srcInfo.Size(){
  return result,fmt.Errorf("renamed destination identity or size changed: %s",target)
 }
 copy(result.SHA256[:],expected)
 result.Mode="sha256"
 result.Bytes=srcInfo.Size()
 result.SourceInfo=srcInfo
 result.FinalInfo=finalInfo
 return result,nil
}

func hashFileContext(ctx context.Context,path string)([32]byte,error){
 var result [32]byte
 f,err:=os.Open(path);if err!=nil{return result,err};defer f.Close()
 h:=sha256.New()
 if _,err=io.Copy(h,&contextReader{ctx:ctx,r:f});err!=nil{return result,err}
 copy(result[:],h.Sum(nil))
 return result,nil
}

// verifyOpenPartial prevents a renamed or symlinked partial path from being
// confused with the inode held open for the verified transfer.
func verifyOpenPartial(path string, opened os.FileInfo) error {
 atPath,err:=os.Lstat(path);if err!=nil{return err}
 if !atPath.Mode().IsRegular()||!os.SameFile(opened,atPath){return fmt.Errorf("partial transfer path changed during copy: %s",path)}
 return nil
}

 // verifySourceUnchanged rejects observed source changes without a redundant
 // full-file hash. Staging artifacts must be immutable while transferring.
func verifySourceUnchanged(opened *os.File,path string,initial os.FileInfo)error{
 current,err:=opened.Stat();if err!=nil{return err}
 atPath,err:=os.Lstat(path);if err!=nil{return err}
 if !current.Mode().IsRegular()||!atPath.Mode().IsRegular()||
  !os.SameFile(initial,current)||!os.SameFile(initial,atPath)||
  current.Size()!=initial.Size()||atPath.Size()!=initial.Size()||
  !current.ModTime().Equal(initial.ModTime())||!atPath.ModTime().Equal(initial.ModTime()){
  return fmt.Errorf("staged source changed during transfer: %s",path)
 }
 return nil
}
