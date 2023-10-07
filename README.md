# Agent Questor

**A modular system for managing autonomous agentic operations, handling goal-driven motion protocols, and validating task execution via symbolic functions and context checks.**

Agent Questor is a robust framework designed to orchestrate autonomous agent actions. It provides a modular architecture for complex agent workflows, enabling goal-driven locomotion, communication using defined motion protocols, and rigorous validation of task execution through symbolic functions and context state awareness.

## Features

*   **Autonomous Agent Management:** Systematically manages the state and progression of multiple autonomous agents within an operation.
*   **Goal-Driven Motion Protocols:** Implements core protocols (`motion_protocol.py`) to guide agents through required sequences of action and navigation based on defined goals.
*   **Symbolic Function Validation:** Leverages core components to validate task success and context adherence using symbolic functions (`symbolic_functions.py`), ensuring robust task execution checks.
*   **Agent Communication:** Provides interfaces for communicating and querying agent activities via focused APIs.
*   **Context & Utility Tools:** Features comprehensive utility modules (`transform.py`, `hunk_apply.py`, `common_helpers.py`) and data gathering tools (`glyph_corpus_builder.py`) to support complex data manipulation and context synchronization.
*   **Core Agent Logic:** Contains the foundational logic for the agent's self-awareness and operational capacity (`ego.py`).

## Architecture

The repository employs a modular design, separating concerns into core operational logic, communication handlers, utility functions, and configuration settings.

### Core Modules

*   **Agent Core (`src/core/`):** Contains the central decision-making structures and protocols, including `ego.py` (self-awareness), `motion_protocol.py` (movement commands), and `mcp_queue.py` (task queuing).
*   **API Services (`src/api/`):** Handles external goals and query processing, allowing agents to interact with the system via goal management APIs (`goal_api.py`, `query_handlers.py`).
*   **Symbolic Validation:** Core validation logic resides in `symbolic_functions.py`, crucial for verifying execution against stipulated task requirements.
*   **Agent Communication (`src/network/`):** Manages external interactions via the `agent_client.py`.

## Setup

### Prerequisites

*   Rust environment (required for the main system dependencies handled by `Cargo.toml`).
*   Command-line tools.

### Installation

1.  Clone the repository:
    ```bash
    git clone https://github.com/jshu2918/agent-questor.git
    cd agent-questor
    ```

2.  Build the project:
    ```bash
    cargo build
    ```

3.  The system relies on TOML files (`config.toml`, `supabase_config.toml`) for runtime configuration and environmental settings. Ensure these files are populated with the necessary operational parameters before running agent workloads.

## Usage

The `agent-questor` system is intended to be employed by defining high-level goals which are then processed sequentially by the core motion and validation protocols.

1.  **Configure:** Populate the configuration files (`config.toml`, `supabase_config.toml`) to define operating environments and external service connections.
2.  **Define Agent Goals:** Utilize the goal APIs (`goal_api.py`) to input target objectives and contextual data for the agents.
3.  **Process Motion:** Agents process the goals using the established `motion_protocol` to execute necessary movements toward the defined targets.
4.  **Validate Execution:** Context checks are continuously performed via `symbolic_functions` to ensure that the movement and task execution fulfill the required symbolic criteria, validating successful task accomplishment.