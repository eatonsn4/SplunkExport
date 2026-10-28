package main

import (
 "context"
 "crypto/sha256"
 "bufio"
 "bytes"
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

// sendSFTP uploads through password-authenticated SSH with strict known_hosts
// verification, a temporary remote name, and destination reconciliation.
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
// deliverRemote dispatches to SFTP or legacy SCP transport based on config.
func deliverRemote(ctx context.Context,c Config,source,rel string)error{
 if c.Protocol=="sftp"{return sendSFTP(ctx,c,source,rel)}
 if c.Protocol=="scp"{return sendSCP(ctx,c,source,rel)}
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

func quoteRemote(s string)string {return "'"+strings.ReplaceAll(s,"'","'\\''")+"'"}
func execRemote(ctx context.Context,client *ssh.Client,command string)error{
 if err:=ctx.Err();err!=nil{return err}
 sess,err:=client.NewSession();if err!=nil{return err};defer sess.Close()
 out,err:=sess.CombinedOutput(command)
 if err!=nil{return fmt.Errorf("SSH remote command: %w: %s",err,strings.TrimSpace(string(out)))}
 return nil
}
func scpAck(r *bufio.Reader)error{
 code,err:=r.ReadByte();if err!=nil{return fmt.Errorf("SCP acknowledgment: %w",err)}
 if code==0{return nil}
 if code==1||code==2{line,_:=r.ReadString('\n');return fmt.Errorf("SCP server rejected operation: %s",strings.TrimSpace(line))}
 return fmt.Errorf("invalid SCP response code %d",code)
}
// sendSCP speaks the legacy SCP sink protocol with acknowledgment checks.
// It requires the destination SSH server to support a standard scp binary and
// POSIX shell commands; Windows is supported as the source OS.
// sendSCP uses the legacy SCP sink protocol and requires POSIX shell tools on
// the destination. Destination existence and remote digests are checked.
func sendSCP(ctx context.Context,c Config,source,rel string)error{
 verify,err:=knownhosts.New(c.KnownHosts);if err!=nil{return err}
 client,err:=ssh.Dial("tcp",c.RemoteHost+":"+strconv.Itoa(c.RemotePort),&ssh.ClientConfig{
 User:c.RemoteUser,Auth:[]ssh.AuthMethod{ssh.Password(c.RemotePassword)},
 HostKeyCallback:verify,Timeout:20*time.Second,
 });if err!=nil{return err};defer client.Close()
 remote:=path.Join(c.RemotePath,filepath.ToSlash(rel))
 if !strings.HasPrefix(remote,"/"){return fmt.Errorf("SCP destination requires an absolute POSIX remote path")}
 temporary:=remote+".splunkexport-part"
 if err=execRemote(ctx,client,"mkdir -p -- "+quoteRemote(path.Dir(remote)));err!=nil{return err}
 if err=execRemote(ctx,client,"test ! -e "+quoteRemote(remote));err!=nil{
  return verifySCPExisting(ctx,client,source,remote)
 }
 input,err:=os.Open(source);if err!=nil{return err};defer input.Close()
 stat,err:=input.Stat();if err!=nil{return err}
 if !stat.Mode().IsRegular(){return fmt.Errorf("SCP source not a regular file")}
 sess,err:=client.NewSession();if err!=nil{return err};defer sess.Close()
 stdin,err:=sess.StdinPipe();if err!=nil{return err}
 stdout,err:=sess.StdoutPipe();if err!=nil{return err}
 var stderr bytes.Buffer;sess.Stderr=&stderr
 if err=sess.Start("scp -t -- "+quoteRemote(temporary));err!=nil{return err}
 ackReader:=bufio.NewReader(stdout)
 if err=scpAck(ackReader);err!=nil{_ =sess.Close();return err}
 if _,err=fmt.Fprintf(stdin,"C0600 %d %s\n",stat.Size(),path.Base(temporary));err!=nil{_ =sess.Close();return err}
 if err=scpAck(ackReader);err!=nil{_ =sess.Close();return err}
 n,err:=io.Copy(stdin,&contextReader{ctx:ctx,r:input})
 if err!=nil{_ =sess.Close();return err}
 if n!=stat.Size(){_ =sess.Close();return fmt.Errorf("short SCP source read %d/%d",n,stat.Size())}
 if _,err=stdin.Write([]byte{0});err!=nil{_ =sess.Close();return err}
 if err=scpAck(ackReader);err!=nil{_ =sess.Close();return err}
 if err=stdin.Close();err!=nil{return err}
 if err=sess.Wait();err!=nil{return fmt.Errorf("SCP sink failed: %w: %s",err,stderr.String())}
 // No-overwrite finalization is serialized by the remote filesystem's
 // hard-link creation; do not use mv or rename that could replace existing data.
 if err=execRemote(ctx,client,"ln -- "+quoteRemote(temporary)+" "+quoteRemote(remote));err!=nil{return err}
 return execRemote(ctx,client,"rm -- "+quoteRemote(temporary))
}

func verifySCPExisting(ctx context.Context,client *ssh.Client,local,remote string)error{
 digest,err:=hashFile(local);if err!=nil{return err}
 cmd:="sha256sum -- "+quoteRemote(remote)
 sess,err:=client.NewSession();if err!=nil{return err}
 out,runErr:=sess.CombinedOutput(cmd);_ =sess.Close()
 if runErr!=nil{
  sess,err=client.NewSession();if err!=nil{return err}
  out,runErr=sess.CombinedOutput("shasum -a 256 -- "+quoteRemote(remote));_ =sess.Close()
  if runErr!=nil{return fmt.Errorf("SCP remote digest unavailable: %w",runErr)}
 }
 parts:=strings.Fields(string(out))
 if len(parts)<1||!strings.EqualFold(parts[0],fmt.Sprintf("%x",digest[:])){
  return fmt.Errorf("SCP existing final output conflicts: %s",remote)
 }
 return nil
}
