/// Whether a node takes connections at the addresses it publishes in one IP family.
#[derive(Clone, Copy, Debug, PartialEq, Eq, derive_more::Display)]
#[display(rename_all = "snake_case")]
pub enum Reachability {
    Reachable,
    Unreachable,
    NotPublished,
    OnlyPrivate,
}
