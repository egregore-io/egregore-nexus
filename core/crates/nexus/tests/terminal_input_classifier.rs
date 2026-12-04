#[path = "../src/daemon/terminal_socket/input_classifier.rs"]
mod input_classifier;

use input_classifier::is_key_bearing;

#[test]
fn terminal_generated_frames_have_no_keys() {
    for frame in [
        b"".as_slice(),
        b"\x1b[I\x1b[O",
        b"\x1b[M !!",
        b"\x1b[<35;771;124M\x1b[<0;1;1m",
        b"\x1b[21;13R",
        b"\x1b[?1;2c\x1b[>0;276;0c",
        b"\x1b]11;rgb:0000/0000/0000\x07",
        b"\x1b]10;rgb:ffff/ffff/ffff\x1b\\",
        b"\x1b[I\x1b[<0;1;1m\x1b[2;3R\x1b[?1;2c\x1b]10;red\x07\x1b[O",
    ] {
        assert!(!is_key_bearing(frame), "{frame:?}");
    }
}

#[test]
fn keys_and_incomplete_or_mixed_reports_are_key_bearing() {
    for frame in [
        b"q".as_slice(),
        b"\x01",
        b"\x03",
        b"\x1b[A",
        b"\x1b[200~hello\x1b[201~",
        b"\x1b[200~\x1b[201~",
        b"\x1b[Oq\x1b[I",
        b"\x1b]10;red\x07q",
        b"q\x1b[21;13R",
        b"\x1b[M !",
        b"\x1b[<0;1;m",
        b"\x1b[21;R",
        b"\x1b[?1;x",
        b"\x1b]11;unterminated",
        b"\x1b]11;\x1b[200~a\x1b[201~\x07",
    ] {
        assert!(is_key_bearing(frame), "{frame:?}");
    }
}
