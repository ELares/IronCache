// SPDX-License-Identifier: MIT OR Apache-2.0
//! What an allocation costs.

/// The bytes the allocator sets aside for a request of `size` bytes.
///
/// An allocator does not hand out odd sizes. It rounds a request up to the next of its size
/// classes, and only that rounded size says how much memory a value takes. These are the classes of
/// jemalloc, the allocator of every build except the one for MSVC: 8, then every multiple of 16 up
/// to 128, then four to each doubling (160, 192, 224, 256, 320, ...). For another allocator the
/// result is an estimate.
#[must_use]
#[inline]
pub const fn allocated_size(size: usize) -> usize {
    if size <= 8 {
        // Nothing is allocated for a request of 0 bytes.
        if size == 0 { 0 } else { 8 }
    } else if size <= 128 {
        (size + 15) & !15
    } else {
        // The classes between two powers of two are a quarter of the lower one apart.
        let shift = (size - 1).ilog2() - 2;
        (((size - 1) >> shift) + 1) << shift
    }
}

#[cfg(test)]
mod tests {
    use super::allocated_size;

    #[test]
    fn a_request_is_rounded_up_to_the_next_size_class() {
        // The table in jemalloc's manual, "SIZE CLASSES", for a 16-byte quantum.
        let classes = [
            8, 16, 32, 48, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 384, 448, 512, 640, 768,
            896, 1024, 1280, 1536, 1792, 2048, 2560, 3072, 3584, 4096, 5120, 6144, 7168, 8192,
            10240, 12288, 14336, 16384, 20480,
        ];
        assert_eq!(allocated_size(0), 0);
        let mut below = 0;
        for class in classes {
            assert_eq!(allocated_size(below + 1), class);
            assert_eq!(allocated_size(class), class);
            below = class;
        }
        assert_eq!(allocated_size(512 << 20), 512 << 20);
        assert_eq!(allocated_size((512 << 20) + 1), 640 << 20);
    }
}
