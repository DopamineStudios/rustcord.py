use serde::{Deserialize, Serialize};
use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign, BitXor, BitXorAssign};

/// Compact 128-bit bitfield backing Discord permissions, intents, and flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[repr(transparent)]
pub struct BitFlags(pub u128);

impl BitFlags {
    pub const EMPTY: Self = Self(0);

    #[inline]
    pub const fn new(value: u128) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn bits(self) -> u128 {
        self.0
    }

    #[inline]
    pub const fn has_flag(self, mask: u128) -> bool {
        (self.0 & mask) == mask
    }

    #[inline]
    pub fn set_flag(&mut self, mask: u128, toggle: bool) {
        if toggle {
            self.0 |= mask;
        } else {
            self.0 &= !mask;
        }
    }

    #[inline]
    pub const fn invert_masked(self, max_value: u128) -> Self {
        Self(self.0 ^ max_value)
    }

    #[inline]
    pub const fn is_subset(self, other: Self) -> bool {
        (self.0 & other.0) == self.0
    }

    #[inline]
    pub const fn is_superset(self, other: Self) -> bool {
        (self.0 & other.0) == other.0
    }
}

impl BitOr for BitFlags {
    type Output = Self;
    #[inline]
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl BitAnd for BitFlags {
    type Output = Self;
    #[inline]
    fn bitand(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
    }
}

impl BitXor for BitFlags {
    type Output = Self;
    #[inline]
    fn bitxor(self, rhs: Self) -> Self {
        Self(self.0 ^ rhs.0)
    }
}

impl BitOrAssign for BitFlags {
    #[inline]
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

impl BitAndAssign for BitFlags {
    #[inline]
    fn bitand_assign(&mut self, rhs: Self) {
        self.0 &= rhs.0;
    }
}

impl BitXorAssign for BitFlags {
    #[inline]
    fn bitxor_assign(&mut self, rhs: Self) {
        self.0 ^= rhs.0;
    }
}

#[cfg(test)]
mod tests {
    use super::BitFlags;

    #[test]
    fn test_flag_operations() {
        let mut flags = BitFlags::new(0b0101);
        assert!(flags.has_flag(0b0100));
        assert!(!flags.has_flag(0b0010));

        flags.set_flag(0b0010, true);
        assert_eq!(flags.bits(), 0b0111);

        flags.set_flag(0b0100, false);
        assert_eq!(flags.bits(), 0b0011);

        let other = BitFlags::new(0b1111);
        assert!(flags.is_subset(other));
        assert!(other.is_superset(flags));
    }
}
