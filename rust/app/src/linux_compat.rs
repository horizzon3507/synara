//! Binary-compatibility shims for the statically linked ONNX Runtime archive.
//!
//! The prebuilt archive used by `ort` is compiled against glibc 2.38's C23
//! `strto*` entry points and GCC 13's cold `std::string` replacement helper.
//! Ubuntu 22.04 (and older enterprise Linux images) do not export those
//! symbols, so the backend cannot link there even though the invoked behavior
//! is unchanged for the ASCII configuration strings ONNX Runtime parses. The
//! small forwarding implementations below make the static archive portable;
//! on newer systems they simply shadow the equivalent libc/libstdc++ routines.

#![cfg(target_os = "linux")]

use std::ffi::{c_char, c_int, c_long, c_longlong, c_ulong, c_ulonglong, c_void};

#[unsafe(no_mangle)]
pub unsafe extern "C" fn __isoc23_strtol(
    nptr: *const c_char,
    endptr: *mut *mut c_char,
    base: c_int,
) -> c_long {
    unsafe { libc::strtol(nptr, endptr, base) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn __isoc23_strtoll(
    nptr: *const c_char,
    endptr: *mut *mut c_char,
    base: c_int,
) -> c_longlong {
    unsafe { libc::strtoll(nptr, endptr, base) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn __isoc23_strtoul(
    nptr: *const c_char,
    endptr: *mut *mut c_char,
    base: c_int,
) -> c_ulong {
    unsafe { libc::strtoul(nptr, endptr, base) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn __isoc23_strtoull(
    nptr: *const c_char,
    endptr: *mut *mut c_char,
    base: c_int,
) -> c_ulonglong {
    unsafe { libc::strtoull(nptr, endptr, base) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn __isoc23_strtoll_l(
    nptr: *const c_char,
    endptr: *mut *mut c_char,
    base: c_int,
    _locale: *mut c_void,
) -> c_longlong {
    unsafe { libc::strtoll(nptr, endptr, base) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn __isoc23_strtoull_l(
    nptr: *const c_char,
    endptr: *mut *mut c_char,
    base: c_int,
    _locale: *mut c_void,
) -> c_ulonglong {
    unsafe { libc::strtoull(nptr, endptr, base) }
}

unsafe fn replace_cold_bytes(p: *mut u8, len1: usize, s: *const u8, len2: usize, how_much: usize) {
    unsafe {
        if len2 != 0 && len2 <= len1 {
            std::ptr::copy(s, p, len2);
        }
        if how_much != 0 && len1 != len2 {
            std::ptr::copy(p.add(len1), p.add(len2), how_much);
        }
        if len2 > len1 {
            let pn = p as usize;
            let sn = s as usize;
            if sn + len2 <= pn + len1 {
                std::ptr::copy(s, p, len2);
            } else if sn >= pn + len1 {
                let poff = (sn - pn) + (len2 - len1);
                std::ptr::copy(p.add(poff), p, len2);
            } else {
                let nleft = (pn + len1) - sn;
                std::ptr::copy(s, p, nleft);
                std::ptr::copy(p.add(len2), p.add(nleft), len2 - nleft);
            }
        }
    }
}

#[allow(non_snake_case)]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn _ZNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEE15_M_replace_coldEPcmPKcmm(
    _this: *mut c_void,
    p: *mut c_char,
    len1: usize,
    s: *const c_char,
    len2: usize,
    how_much: usize,
) {
    unsafe {
        replace_cold_bytes(p.cast(), len1, s.cast(), len2, how_much);
    }
}

#[allow(non_snake_case)]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn _ZNSt7__cxx1112basic_stringIwSt11char_traitsIwESaIwEE15_M_replace_coldEPwmPKwmm(
    _this: *mut c_void,
    p: *mut u32,
    len1: usize,
    s: *const u32,
    len2: usize,
    how_much: usize,
) {
    const WCHAR_BYTES: usize = std::mem::size_of::<u32>();
    unsafe {
        replace_cold_bytes(
            p.cast(),
            len1 * WCHAR_BYTES,
            s.cast(),
            len2 * WCHAR_BYTES,
            how_much * WCHAR_BYTES,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_bytes(len1: usize, src_offset: isize, len2: usize, how_much: usize) {
        let mut data: Vec<u8> = (0..160u8).collect();
        let original = data.clone();
        let p_offset = 40usize;
        let src_offset_abs = (p_offset as isize + src_offset) as usize;
        unsafe {
            replace_cold_bytes(
                data.as_mut_ptr().add(p_offset),
                len1,
                data.as_ptr().add(src_offset_abs),
                len2,
                how_much,
            );
        }

        let mut expected = Vec::new();
        expected.extend_from_slice(&original[src_offset_abs..src_offset_abs + len2]);
        expected.extend_from_slice(&original[p_offset + len1..p_offset + len1 + how_much]);
        assert_eq!(
            &data[p_offset..p_offset + len2 + how_much],
            expected.as_slice(),
            "len1={len1} src_offset={src_offset} len2={len2} how_much={how_much}"
        );
    }

    #[test]
    fn replace_cold_matches_logical_overlapping_replacements() {
        check_bytes(8, 2, 4, 6); // shrinking replacement overlapping the removed bytes
        check_bytes(4, -4, 8, 6); // source ends at the old range's end
        check_bytes(2, 3, 8, 9); // source starts after the old range and overlaps the tail
        check_bytes(6, 3, 10, 7); // source straddles the middle of the old range
    }

    #[test]
    fn wchar_replace_cold_uses_element_lengths() {
        let mut data: Vec<u32> = (0..120u32).collect();
        let original = data.clone();
        let p_offset = 30usize;
        let len1 = 2usize;
        let len2 = 6usize;
        let how_much = 7usize;
        let src_offset = 3usize;
        unsafe {
            _ZNSt7__cxx1112basic_stringIwSt11char_traitsIwESaIwEE15_M_replace_coldEPwmPKwmm(
                std::ptr::null_mut(),
                data.as_mut_ptr().add(p_offset),
                len1,
                data.as_ptr().add(p_offset + src_offset),
                len2,
                how_much,
            );
        }

        let mut expected = Vec::new();
        expected.extend_from_slice(&original[p_offset + src_offset..p_offset + src_offset + len2]);
        expected.extend_from_slice(&original[p_offset + len1..p_offset + len1 + how_much]);
        assert_eq!(
            &data[p_offset..p_offset + len2 + how_much],
            expected.as_slice()
        );
    }
}
