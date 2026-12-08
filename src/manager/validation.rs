use crate::proto_types::manager_v1 as pb;
use crate::v1;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ManagerValidationError {
    #[error("{field} must not be empty")]
    Empty { field: &'static str },
    #[error("{field} exceeds the maximum length")]
    TooLong { field: &'static str },
    #[error("{field} contains a control character")]
    ControlCharacter { field: &'static str },
}

/// Whether an Issue may be created without source evidence: a person filing
/// it, or importing it from another tracker, vouches for it in place of the
/// evidence. An agent's import, or a detection, still needs its evidence.
pub(crate) fn may_create_without_evidence(
    creation_basis: i32,
    actor_audit: Option<&pb::ActorAudit>,
) -> bool {
    matches!(
        v1::CreationBasis::try_from(creation_basis),
        Ok(v1::CreationBasis::Explicit | v1::CreationBasis::Imported)
    ) && actor_audit.is_some_and(|audit| audit.actor_kind == v1::ActorKind::Human as i32)
}

#[cfg(test)]
pub(crate) fn validate_identifier(
    field: &'static str,
    value: &str,
) -> Result<(), ManagerValidationError> {
    if value.is_empty() {
        return Err(ManagerValidationError::Empty { field });
    }
    if value.len() > 4096 {
        return Err(ManagerValidationError::TooLong { field });
    }
    if value.chars().any(char::is_control) {
        return Err(ManagerValidationError::ControlCharacter { field });
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn validate_idempotency_key(value: &str) -> Result<(), ManagerValidationError> {
    validate_identifier("idempotency_key", value)
}

#[cfg(test)]
pub(crate) fn validate_canonical_target(value: &str) -> Result<(), ManagerValidationError> {
    validate_identifier("canonical_target", value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn audit(kind: v1::ActorKind) -> pb::ActorAudit {
        pb::ActorAudit {
            actor_id: "someone".into(),
            actor_kind: kind as i32,
            ..Default::default()
        }
    }

    #[test]
    fn only_a_human_explicit_or_imported_issue_is_created_without_evidence() {
        let human = audit(v1::ActorKind::Human);
        let agent = audit(v1::ActorKind::InternalAgent);
        let cases = [
            (v1::CreationBasis::Explicit, Some(&human), true),
            (v1::CreationBasis::Explicit, Some(&agent), false),
            (v1::CreationBasis::Explicit, None, false),
            (v1::CreationBasis::AutoDetected, Some(&human), false),
            (v1::CreationBasis::Unspecified, Some(&human), false),
            (v1::CreationBasis::Imported, Some(&human), true),
            (v1::CreationBasis::Imported, Some(&agent), false),
            (v1::CreationBasis::Imported, None, false),
        ];
        for (basis, actor, expected) in cases {
            assert_eq!(
                may_create_without_evidence(basis as i32, actor),
                expected,
                "{basis:?} by {:?}",
                actor.map(|audit| audit.actor_kind)
            );
        }
    }

    #[test]
    fn accepts_normal_manager_identifiers() {
        validate_idempotency_key("chat:thread-1:create").expect("valid key");
        validate_canonical_target("candidate/c-1").expect("valid target");
    }

    #[test]
    fn rejects_empty_control_and_oversized_identifiers() {
        assert_eq!(
            validate_idempotency_key(""),
            Err(ManagerValidationError::Empty {
                field: "idempotency_key"
            })
        );
        assert_eq!(
            validate_canonical_target("bad\nid"),
            Err(ManagerValidationError::ControlCharacter {
                field: "canonical_target"
            })
        );
        assert_eq!(
            validate_idempotency_key(&"x".repeat(4097)),
            Err(ManagerValidationError::TooLong {
                field: "idempotency_key"
            })
        );
    }
}
