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
func copyVerified(ctx context.Context, source, target string, guard func() error) error {
 if err:=ctx.Err();err!=nil{return err}
 if guard!=nil{if err:=guard();err!=nil{return err}}
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{return err}
 // A directory lock serializes cooperating SplunkExport processes across
 // peers that share this destination. It cannot stop an external writer that
 // ignores the lock; rename does not provide cross-platform NOREPLACE.
 lock:=target+".splunkexport-lock"
 if err:=os.Mkdir(lock,0700);err!=nil{
  if errors.Is(err,os.ErrExist){return fmt.Errorf("destination locked by another transfer: %s",target)}
  return fmt.Errorf("create destination transfer lock %s: %w",lock,err)
 }
 defer func(){if err:=os.Remove(lock);err!=nil{log.Printf("remove transfer lock %s: %v",lock,err)}}()
 if _,err:=os.Lstat(target);err==nil{return fmt.Errorf("%w: %s",errDestinationExists,target)
 }else if !errors.Is(err,os.ErrNotExist){return err}

 src,err:=os.Open(source);if err!=nil{return err};defer src.Close()
 srcInfo,err:=src.Stat();if err!=nil{return err}
 if !srcInfo.Mode().IsRegular(){return fmt.Errorf("transfer source is not a regular file: %s",source)}

 tmp:=target+".part"
 if info,err:=os.Lstat(tmp);err==nil {
  if !info.Mode().IsRegular(){return fmt.Errorf("partial transfer is not a regular file: %s",tmp)}
 }else if !errors.Is(err,os.ErrNotExist){return err}
 dst,err:=os.OpenFile(tmp,os.O_RDWR|os.O_CREATE,0600)
 if err!=nil{return err}
 defer dst.Close()
 partInfo,err:=dst.Stat();if err!=nil{return err}
 if !partInfo.Mode().IsRegular(){return fmt.Errorf("partial transfer is not a regular file: %s",tmp)}
 if err=verifyOpenPartial(tmp,partInfo);err!=nil{return err}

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
  if _,err=io.CopyN(io.MultiWriter(srcHash,h),&contextReader{ctx:ctx,r:src},prefix);err!=nil{return fmt.Errorf("read source prefix: %w",err)}
  if _,err=dst.Seek(0,io.SeekStart);err!=nil{return err}
  if _,err=io.CopyN(partHash,&contextReader{ctx:ctx,r:dst},prefix);err!=nil{return fmt.Errorf("read partial prefix: %w",err)}
  if !equalDigest(srcHash.Sum(nil),partHash.Sum(nil)){
   log.Printf("discarding corrupt or stale partial transfer %s",tmp)
   prefix=0
   h.Reset()
  }
 }
 if prefix==0{
  if err=dst.Truncate(0);err!=nil{return err}
  if _,err=src.Seek(0,io.SeekStart);err!=nil{return err}
 }
 if _,err=dst.Seek(prefix,io.SeekStart);err!=nil{return err}
 if _,err=src.Seek(prefix,io.SeekStart);err!=nil{return err}
 written,err:=io.Copy(io.MultiWriter(dst,h),&contextReader{ctx:ctx,r:src})
 if err!=nil{return fmt.Errorf("transfer interrupted at byte %d: %w",prefix+written,err)}
 if err=ctx.Err();err!=nil{return err}
 if prefix+written!=srcInfo.Size(){return fmt.Errorf("source size changed during transfer (%d != %d)",prefix+written,srcInfo.Size())}
 if err=dst.Sync();err!=nil{return fmt.Errorf("sync partial transfer: %w",err)}

 // Read back both the persisted destination and current source. Comparing
 // both prevents a changing staged source from being marked delivered.
 expected:=h.Sum(nil)
 tempHash,err:=hashFileContext(ctx,tmp);if err!=nil{return fmt.Errorf("hash partial destination: %w",err)}
 currentHash,err:=hashFileContext(ctx,source);if err!=nil{return fmt.Errorf("hash source after transfer: %w",err)}
 if !equalDigest(expected,tempHash[:])||!equalDigest(expected,currentHash[:]){
  return fmt.Errorf("SHA-256 verification failed, refusing publication: %s",tmp)
 }
 if guard!=nil{if err=guard();err!=nil{return err}}
 if err=ctx.Err();err!=nil{return err}
 if err=verifyOpenPartial(tmp,partInfo);err!=nil{return err}

 // A same-filesystem rename changes the directory entry, not the data;
 // this avoids a second full NFS write. The lock serializes cooperating
 // exporters. Recheck final existence immediately before rename so a file
 // created during verification is never knowingly overwritten.
 if err=dst.Close();err!=nil{return fmt.Errorf("close verified partial: %w",err)}
 if _,err=os.Lstat(target);err==nil{return fmt.Errorf("%w: %s",errDestinationExists,target)
 }else if !errors.Is(err,os.ErrNotExist){return err}
 if err=os.Rename(tmp,target);err!=nil{return fmt.Errorf("rename verified partial to final destination: %w",err)}
 // On failure after publication, retain final for explicit checksum
 // reconciliation. Do not delete the final name and risk data loss.
 if guard!=nil{if err=guard();err!=nil{return err}}
 finalHash,err:=hashFileContext(ctx,target)
 if err!=nil{return fmt.Errorf("verify renamed destination: %w",err)}
 if !equalDigest(expected,finalHash[:]){return fmt.Errorf("renamed destination SHA-256 mismatch: %s",target)}
 return nil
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
