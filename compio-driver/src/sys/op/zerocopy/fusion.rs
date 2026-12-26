use rustix::net::SendFlags;

use super::{iour, poll};
use crate::AsSocketState;

crate::macros::fuse_op! {
    <T: IoBuf, S: AsSocketState> SendZc(fd: S, buffer: T, flags: SendFlags);
    <T: IoVectoredBuf, S: AsSocketState> SendVectoredZc(fd: S, buffer: T, flags: SendFlags);
    <T: IoBuf, S: AsFd> SendToZc(fd: S, buffer: T, addr: SockAddr, flags: SendFlags);
    <T: IoVectoredBuf, S: AsFd> SendToVectoredZc(fd: S, buffer: T, addr: SockAddr, flags: SendFlags);
    <T: IoVectoredBuf, C: IoBuf, S: AsFd> SendMsgZc(fd: S, buffer: T, control: C, addr: Option<SockAddr>, flags: SendFlags);
}
