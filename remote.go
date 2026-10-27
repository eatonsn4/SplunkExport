package main

import (
 "context"
 "crypto/sha256"
 "errors"
 "fmt"
 "io"
 "os"
 "path"
 "path/filepath"
 "strconv"
 "strings"
 "time"

 "github.com/pkg/sftp"
 "golang.org/x/crypto/ssh"
 "golang.org/x/crypto/ssh/knownhosts"
)

func sendSFTP(ctx context.Context,c Config,source,rel string)error{
 verify,err:=knownhosts.New(c.KnownHosts);if err!=nil{return err}
 client,err:=ssh.Dial("tcp",c.RemoteHost+":"+strconv.Itoa(c.RemotePort),&ssh.ClientConfig{
  User:c.RemoteUser,
  Auth:[]ssh.AuthMethod{ssh.Password(c.RemotePassword)},
  HostKeyCallback:verify,
  Timeout:20*time.Second,
 });if err!=nil{return err}
 defer client.Close()
 s,err:=sftp.NewClient(client);if err!=nil{return err};defer s.Close()
 dst:=path.Join(c.RemotePath,filepath.ToSlash(rel))
 if err=s.MkdirAll(path.Dir(dst));err!=nil{return err}
 if _,err=s.Stat(dst);err==nil{return verifyExistingRemote(s,source,dst)}else if !os.IsNotExist(err){return err}
 tmp:=dst+".splunkexport-part"
 input,err:=os.Open(source);if err!=nil{return err};defer input.Close()
 stat,err:=input.Stat();if err!=nil{return err}
 output,err:=s.OpenFile(tmp,os.O_CREATE|os.O_TRUNC|os.O_WRONLY);if err!=nil{return err}
 written,copyErr:=io.Copy(output,&contextReader{ctx:ctx,r:input})
 closeErr:=output.Close()
 if copyErr!=nil{return copyErr}
 if closeErr!=nil{return closeErr}
 if written!=stat.Size(){return fmt.Errorf("short remote upload: wrote %d expected %d",written,stat.Size())}
 uploaded,err:=s.Stat(tmp);if err!=nil{return err}
 if uploaded.Size()!=stat.Size(){return fmt.Errorf("remote size mismatch %d != %d",uploaded.Size(),stat.Size())}
 if _,err=s.Stat(dst);err==nil{return verifyExistingRemote(s,source,dst)}else if !os.IsNotExist(err){return err}
 if err=s.Rename(tmp,dst);err!=nil{return err}
 return nil
}

type contextReader struct {ctx context.Context;r io.Reader}
func (r *contextReader)Read(buf []byte)(int,error){
 if err:=r.ctx.Err();err!=nil{return 0,err}
 return r.r.Read(buf)
}

// For remote SCP servers, use the SFTP subsystem if provided by the server.
// This supports password auth without executing shell commands on the remote host.
func deliverRemote(ctx context.Context,c Config,source,rel string)error{
 if c.Protocol=="sftp"{return sendSFTP(ctx,c,source,rel)}
 if c.Protocol=="scp"{return fmt.Errorf("SCP requires protocol acknowledgment support; unsupported in this build") }
 return fmt.Errorf("unsupported remote transport %q",strings.TrimSpace(c.Protocol))
}

// remoteFreeSpace returns the remote destination's available bytes when the
// SFTP server implements the OpenSSH statvfs extension.
func remoteFreeSpace(c Config)(uint64,error){
 verify,err:=knownhosts.New(c.KnownHosts);if err!=nil{return 0,err}
 client,err:=ssh.Dial("tcp",c.RemoteHost+":"+strconv.Itoa(c.RemotePort),&ssh.ClientConfig{
 User:c.RemoteUser,Auth:[]ssh.AuthMethod{ssh.Password(c.RemotePassword)},
 HostKeyCallback:verify,Timeout:20*time.Second,
 });if err!=nil{return 0,err};defer client.Close()
 s,err:=sftp.NewClient(client);if err!=nil{return 0,err};defer s.Close()
 v,err:=s.StatVFS(c.RemotePath);if err!=nil{return 0,err}
 return v.FreeSpace(),nil
}

func verifyExistingRemote(s *sftp.Client,local,remote string)error{
 src,err:=os.Open(local);if err!=nil{return err};defer src.Close()
 remoteFile,err:=s.Open(remote);if err!=nil{return err};defer remoteFile.Close()
 localHash:=sha256.New()
 remoteHash:=sha256.New()
 localN,err:=io.Copy(localHash,src);if err!=nil{return err}
 remoteN,err:=io.Copy(remoteHash,remoteFile);if err!=nil{return err}
 if localN!=remoteN||!equalDigest(localHash.Sum(nil),remoteHash.Sum(nil)){
  return fmt.Errorf("remote destination conflict, content differs: %s",remote)
 }
 return nil
}
func equalDigest(a,b []byte)bool{
 if len(a)!=len(b){return false}
 var different byte
 for i:=range a{different|=a[i]^b[i]}
 return different==0
}
var _=errors.New
