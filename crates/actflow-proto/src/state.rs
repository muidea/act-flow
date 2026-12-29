use serde::{Deserialize, Serialize};

/// 6-state controlled aggregate state machine for a `WorkflowRun`.
/// Strictly isomorphic with frontend `WORKFLOW_STATUS_META`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum WorkflowRunStatus {
    #[default]
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Skipped,
}

impl WorkflowRunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "Queued",
            Self::Running => "Running",
            Self::Succeeded => "Succeeded",
            Self::Failed => "Failed",
            Self::Cancelled => "Cancelled",
            Self::Skipped => "Skipped",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "Queued" => Some(Self::Queued),
            "Running" => Some(Self::Running),
            "Succeeded" => Some(Self::Succeeded),
            "Failed" => Some(Self::Failed),
            "Cancelled" => Some(Self::Cancelled),
            "Skipped" => Some(Self::Skipped),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::Skipped
        )
    }

    /// Validate legal state transitions for `WorkflowRun`.
    pub fn can_transition_to(self, next: Self) -> bool {
        if self == next {
            return true;
        }
        matches!(
            (self, next),
            (
                Self::Queued,
                Self::Running | Self::Skipped | Self::Cancelled | Self::Failed
            ) | (
                Self::Running,
                Self::Succeeded | Self::Failed | Self::Cancelled | Self::Skipped
            )
        )
    }
}

/// 7-state controlled state machine for a `JobRun`.
/// Strictly isomorphic with frontend `JOB_STATUS_META`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JobRunStatus {
    #[default]
    Queued,
    Preparing,
    Running,
    Succeeded,
    Failed,
    Cancelled,
    Skipped,
}

impl JobRunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "Queued",
            Self::Preparing => "Preparing",
            Self::Running => "Running",
            Self::Succeeded => "Succeeded",
            Self::Failed => "Failed",
            Self::Cancelled => "Cancelled",
            Self::Skipped => "Skipped",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "Queued" => Some(Self::Queued),
            "Preparing" => Some(Self::Preparing),
            "Running" => Some(Self::Running),
            "Succeeded" => Some(Self::Succeeded),
            "Failed" => Some(Self::Failed),
            "Cancelled" => Some(Self::Cancelled),
            "Skipped" => Some(Self::Skipped),
            _ => None,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::Skipped
        )
    }

    /// Map job state to GitHub Commit Status API `state` value.
    pub fn to_github_status_state(&self) -> &'static str {
        match self {
            Self::Queued | Self::Preparing | Self::Running => "pending",
            Self::Succeeded | Self::Skipped => "success",
            Self::Failed => "failure",
            Self::Cancelled => "error",
        }
    }

    /// Map terminal job state to GitHub Actions `needs.<job>.result` string.
    pub fn to_needs_result(&self) -> &'static str {
        match self {
            Self::Succeeded => "success",
            Self::Failed => "failure",
            Self::Cancelled => "cancelled",
            Self::Skipped => "skipped",
            Self::Queued | Self::Preparing | Self::Running => "pending",
        }
    }

    /// Validate legal state transitions for `JobRun`.
    pub fn can_transition_to(self, next: Self) -> bool {
        if self == next {
            return true;
        }
        matches!(
            (self, next),
            (
                Self::Queued,
                Self::Preparing | Self::Skipped | Self::Cancelled
            ) | (
                Self::Preparing,
                Self::Running | Self::Failed | Self::Cancelled
            ) | (
                Self::Running,
                Self::Succeeded | Self::Failed | Self::Cancelled
            )
        )
    }
}

/// Execution phase of a single step within a job.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepPhase {
    Pre,
    #[default]
    Main,
    Post,
}

impl StepPhase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pre => "pre",
            Self::Main => "main",
            Self::Post => "post",
        }
    }
}

/// Origin of a workflow run trigger.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerSource {
    #[default]
    Poller,
    Manual,
    Local,
}

impl TriggerSource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Poller => "poller",
            Self::Manual => "manual",
            Self::Local => "local",
        }
    }
}

/// Standard GitHub Actions event names supported in Phase 1.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventName {
    #[default]
    Push,
    PullRequest,
    WorkflowDispatch,
}

impl EventName {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Push => "push",
            Self::PullRequest => "pull_request",
            Self::WorkflowDispatch => "workflow_dispatch",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "push" => Some(Self::Push),
            "pull_request" => Some(Self::PullRequest),
            "workflow_dispatch" => Some(Self::WorkflowDispatch),
            _ => None,
        }
    }
}

/// Sandbox backend classification.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackendKind {
    #[default]
    Host,
    Docker,
    Skip,
}

impl BackendKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Host => "host",
            Self::Docker => "docker",
            Self::Skip => "skip",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_state_transitions_enforce_guards() {
        assert!(JobRunStatus::Queued.can_transition_to(JobRunStatus::Preparing));
        assert!(JobRunStatus::Preparing.can_transition_to(JobRunStatus::Running));
        assert!(JobRunStatus::Running.can_transition_to(JobRunStatus::Succeeded));
        assert!(!JobRunStatus::Queued.can_transition_to(JobRunStatus::Succeeded));
        assert!(!JobRunStatus::Succeeded.can_transition_to(JobRunStatus::Running));
    }
}
