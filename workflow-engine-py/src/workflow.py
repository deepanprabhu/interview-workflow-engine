from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from src.activities import (
        execute_conditional_node,
        execute_output_node,
        execute_send_email_node,
        execute_web_node,
        make_http_request,
    )
    from src.types import (
        ConditionalNode,
        LoopNode,
        NodeResult,
        OutputNode,
        SendEmailNode,
        VariableValue,
        WebNode,
        WorkflowInput,
        WorkflowResult,
    )


@workflow.defn
class HelloWorld:
    """Hello-world workflow to verify Temporal setup."""

    @workflow.run
    async def run(self) -> str:
        answer = await workflow.execute_activity(
            make_http_request,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=RetryPolicy(maximum_attempts=2),
        )
        return f"The answer is {answer}"


@workflow.defn
class ExecuteWorkflow:
    def __init__(self):
        self.definition = None
        self.activity_args = {
            "start_to_close_timeout": timedelta(seconds=60),
            "retry_policy": RetryPolicy(
                initial_interval=timedelta(seconds=1),
                maximum_attempts=2,
            ),
        }

    async def _execute_node(
        self, node, variables: dict[str, VariableValue]
    ) -> NodeResult:
        """Execute a single node (Web, Conditional, SendEmail, Output, or Loop)."""
        match node:
            case WebNode():
                return await workflow.execute_activity(
                    execute_web_node,
                    args=[node.data.actions, variables, self.definition.edges, node.id],
                    **self.activity_args,
                )
            case ConditionalNode():
                return await workflow.execute_activity(
                    execute_conditional_node,
                    args=[node.data, variables, self.definition.edges, node.id],
                    **self.activity_args,
                )
            case SendEmailNode():
                return await workflow.execute_activity(
                    execute_send_email_node,
                    args=[node.data, variables, self.definition.edges, node.id],
                    **self.activity_args,
                )
            case OutputNode():
                return await workflow.execute_activity(
                    execute_output_node,
                    args=[node.data, variables, self.definition.edges, node.id],
                    **self.activity_args,
                )
            case LoopNode():
                return await self._execute_loop_node(node, variables)
            case _:
                raise RuntimeError(f"Unknown node type: {node.type}")

    async def _execute_loop_node(
        self, node: LoopNode, variables: dict[str, VariableValue]
    ) -> NodeResult:
        """
        Execute a LoopNode by iterating over a list variable and executing
        the body nodes for each item. Accumulates specified variables into lists.
        """
        loop_var = variables.get(node.data.loop_variable)
        if not isinstance(loop_var, list):
            raise RuntimeError(
                f"Loop variable '{node.data.loop_variable}' is not a list"
            )

        # Initialize accumulators as empty lists
        accumulators: dict[str, list[str]] = {
            var_name: [] for var_name in node.data.accumulate
        }

        # Execute loop body for each item
        for idx, item in enumerate(loop_var, start=1):
            workflow.logger.info(f"Loop iteration {idx}/{len(loop_var)} for {node.id}")

            # Set loop variables (loopItem and loopIndex available in body)
            iteration_vars = {
                **variables,
                "loopItem": item,
                "loopIndex": idx,
            }

            # Execute loop body subgraph starting from body_node_id
            iteration_vars = await self._execute_loop_body(
                node.data.body_node_id, iteration_vars
            )

            # Collect accumulator values after iteration
            for var_name in node.data.accumulate:
                value = iteration_vars.get(var_name, "")
                # Convert to string if not already (maintain list consistency)
                accumulators[var_name].append(str(value) if value else "")

        # Add accumulated lists to variables
        for var_name, accumulated_list in accumulators.items():
            variables[var_name] = accumulated_list

        # Find next node after loop completes
        next_edge = next(
            (e for e in self.definition.edges if e.source == node.id), None
        )
        return NodeResult(
            next_node_id=next_edge.target if next_edge else None,
            variables=variables,
        )

    async def _execute_loop_body(
        self, body_node_id: str, variables: dict[str, VariableValue]
    ) -> dict[str, VariableValue]:
        """Execute the loop body subgraph starting from body_node_id."""
        current_body_node_id: str | None = body_node_id

        while current_body_node_id is not None:
            body_node = next(
                (n for n in self.definition.nodes if n.id == current_body_node_id),
                None,
            )
            if body_node is None:
                raise RuntimeError(f"Loop body node not found: {current_body_node_id}")

            workflow.logger.info(f"  Executing loop body node {body_node.id}")

            # Execute the body node (but don't allow nested loops in body for now)
            body_result: NodeResult
            match body_node:
                case WebNode():
                    body_result = await workflow.execute_activity(
                        execute_web_node,
                        args=[
                            body_node.data.actions,
                            variables,
                            self.definition.edges,
                            body_node.id,
                        ],
                        **self.activity_args,
                    )
                case ConditionalNode():
                    body_result = await workflow.execute_activity(
                        execute_conditional_node,
                        args=[
                            body_node.data,
                            variables,
                            self.definition.edges,
                            body_node.id,
                        ],
                        **self.activity_args,
                    )
                case SendEmailNode():
                    body_result = await workflow.execute_activity(
                        execute_send_email_node,
                        args=[
                            body_node.data,
                            variables,
                            self.definition.edges,
                            body_node.id,
                        ],
                        **self.activity_args,
                    )
                case _:
                    raise RuntimeError(
                        f"Unsupported node type in loop body: {body_node.type}"
                    )

            variables = body_result.variables
            current_body_node_id = body_result.next_node_id

        return variables

    @workflow.run
    async def run(self, input: WorkflowInput) -> WorkflowResult:
        self.definition = input.definition
        variables: dict[str, VariableValue] = {
            **self.definition.variables,
            **input.inputs,
        }

        # Find root node: the node with no incoming edges
        target_ids = {e.target for e in self.definition.edges}
        root_node = next(
            (n for n in self.definition.nodes if n.id not in target_ids), None
        )
        if root_node is None:
            raise RuntimeError("No root node found (node with no incoming edges)")

        current_node_id: str | None = root_node.id

        while current_node_id is not None:
            node = next(
                (n for n in self.definition.nodes if n.id == current_node_id), None
            )
            if node is None:
                raise RuntimeError(f"Node not found: {current_node_id}")

            workflow.logger.info(f"Executing node {node.id} ({node.type})")

            # Execute the node using helper method
            result = await self._execute_node(node, variables)

            variables = result.variables
            current_node_id = result.next_node_id

        workflow.logger.info("Workflow complete", variables)
        return WorkflowResult(final_variables=variables)
