use std::str::FromStr;

const SPIN: &str = "spin";
const PARK: &str = "park";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Pace {
    Spinning,
    Parking,
}

impl FromStr for Pace {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            SPIN => Ok(Self::Spinning),
            PARK => Ok(Self::Parking),
            other => Err(format!("{other} is neither {SPIN} nor {PARK}")),
        }
    }
}
