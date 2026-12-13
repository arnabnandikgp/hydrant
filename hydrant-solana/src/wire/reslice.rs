use {
    super::{
        ACCOUNT_INFO, INFO_DATA, MAX_PREFIX, UPDATE_ACCOUNT, data_field_len, field_len,
        put_key_and_len,
    },
    bytes::{Buf, BufMut},
    prost::encoding::{decode_varint, encoded_len_varint, key_len},
};

pub fn resliced_prefix(
    prefix: &[u8],
    data_len: usize,
    selected_len: usize,
    scratch: &mut [u8; MAX_PREFIX],
) -> usize {
    let Some((account_len, info_len, body)) = split_prefix(prefix, data_len) else {
        scratch[..prefix.len()].copy_from_slice(prefix);
        return prefix.len();
    };
    let info = info_len - data_field_len(data_len) + data_field_len(selected_len);
    let account = account_len - field_len(ACCOUNT_INFO, info_len) + field_len(ACCOUNT_INFO, info);
    let mut out = &mut scratch[..];
    put_key_and_len(UPDATE_ACCOUNT, account, &mut out);
    put_key_and_len(ACCOUNT_INFO, info, &mut out);
    out.put_slice(body);
    if selected_len != 0 {
        put_key_and_len(INFO_DATA, selected_len, &mut out);
    }
    MAX_PREFIX - out.len()
}

fn split_prefix(prefix: &[u8], data_len: usize) -> Option<(usize, usize, &[u8])> {
    let mut rest = prefix;
    decode_varint(&mut rest).ok()?;
    let account_len = decode_varint(&mut rest).ok()? as usize;
    decode_varint(&mut rest).ok()?;
    let info_len = decode_varint(&mut rest).ok()? as usize;
    let data_header = match data_len {
        0 => 0,
        len => key_len(INFO_DATA) + encoded_len_varint(len as u64),
    };
    let body = rest.get(..rest.remaining().checked_sub(data_header)?)?;
    Some((account_len, info_len, body))
}
