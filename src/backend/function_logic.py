"""
DEVELOPER CODE - IMPLEMENT YOUR BUSINESS LOGIC HERE

This file contains the business logic for your Lambda function.
You should implement the process_request() method with your custom logic.

The handler.py file is infrastructure code and should NOT be modified.
"""

import logging
from typing import Dict, Any
from chask_foundation.backend.models import OrchestrationEvent
from api.orchestrator_requests import orchestrator_api_manager
from api.pipeline_requests import pipeline_api_manager

logger = logging.getLogger()
logger.setLevel(logging.INFO)


class FunctionBackend:
    """
    Backend class containing business logic for EditPipelineNodesFn.

    Edits existing pipelines using fetch-modify-save pattern:
    1. Fetch current pipeline state via get_pipeline
    2. Apply modifications (add/update/remove nodes and edges)
    3. Save full modified state via update_pipeline (replace semantics)

    The handler (infrastructure code) automatically:
    - Sends responses to the orchestrator
    - Preserves test flags
    - Handles errors and exceptions
    - Frees the agent
    """

    def __init__(self, orchestration_event: OrchestrationEvent):
        self.orchestration_event = orchestration_event
        logger.info(f"Initialized FunctionBackend for org: {orchestration_event.organization.organization_id}")

    def process_request(self) -> str:
        """
        Edit pipeline nodes and edges via fetch-modify-save.

        Returns:
            String result describing what was updated

        Raises:
            ValueError: If required parameters are missing or no updates provided
            Exception: If the API call fails
        """
        tool_args = self._extract_tool_args()
        creds = self._get_api_credentials()

        # 1. Required parameter
        pipeline_id = tool_args.get("pipeline_id")
        if not pipeline_id:
            raise ValueError("Missing required parameter: pipeline_id")

        # 2. Optional parameters
        new_nodes = tool_args.get("nodes")
        new_edges = tool_args.get("edges")
        remove_node_ids = tool_args.get("remove_node_ids")
        remove_edge_ids = tool_args.get("remove_edge_ids")
        title = tool_args.get("title")
        description = tool_args.get("description")

        has_update = any([new_nodes, new_edges, remove_node_ids, remove_edge_ids,
                          title is not None, description is not None])
        if not has_update:
            raise ValueError(
                "At least one of 'nodes', 'edges', 'title', 'description', "
                "'remove_node_ids', or 'remove_edge_ids' must be provided"
            )

        # 3. Fetch current pipeline
        response = pipeline_api_manager.call(
            "get_pipeline", pipeline_id=str(pipeline_id), **creds
        )
        if response.get("status_code") not in (200, 201):
            raise Exception(f"Failed to fetch pipeline: {response.get('error', 'Unknown')}")

        pipeline_data = response.get("pipeline", response)
        current_nodes = pipeline_data.get("nodes", [])
        current_edges = pipeline_data.get("edges", [])

        # 4. Remove nodes
        if remove_node_ids:
            remove_set = {str(rid) for rid in remove_node_ids}
            current_nodes = [n for n in current_nodes if str(n.get("id")) not in remove_set]
            # Also remove edges connected to removed nodes
            current_edges = [
                e for e in current_edges
                if str(e.get("source")) not in remove_set
                and str(e.get("target")) not in remove_set
            ]

        # 5. Remove edges
        if remove_edge_ids:
            remove_set = {str(rid) for rid in remove_edge_ids}
            current_edges = [e for e in current_edges if str(e.get("id")) not in remove_set]

        # 6. Add/update nodes
        if new_nodes:
            self._normalize_nodes(new_nodes)
            existing_ids = {str(n.get("id")) for n in current_nodes}
            for node in new_nodes:
                node_id = str(node.get("id", ""))
                if node_id and node_id in existing_ids:
                    # Update existing node
                    for i, cn in enumerate(current_nodes):
                        if str(cn.get("id")) == node_id:
                            current_nodes[i].update(node)
                            break
                else:
                    # Add new node
                    current_nodes.append(node)

        # 7. Add/update edges
        if new_edges:
            self._normalize_edges(new_edges)
            existing_ids = {str(e.get("id")) for e in current_edges}
            for edge in new_edges:
                edge_id = str(edge.get("id", ""))
                if edge_id and edge_id in existing_ids:
                    # Update existing edge
                    for i, ce in enumerate(current_edges):
                        if str(ce.get("id")) == edge_id:
                            current_edges[i].update(edge)
                            break
                else:
                    # Add new edge
                    current_edges.append(edge)

        # 8. Update title/description via separate endpoint
        if title is not None or description is not None:
            pipeline_api_manager.call(
                "edit_title_description",
                pipeline_id=str(pipeline_id),
                title=title or pipeline_data.get("title", ""),
                description=description or pipeline_data.get("description", ""),
                **creds,
            )

        # 9. Build payload and save
        pipeline_payload = {
            "id": pipeline_id,
            "nodes": current_nodes,
            "edges": current_edges,
        }

        response = pipeline_api_manager.call(
            "update_pipeline", pipeline=pipeline_payload, **creds
        )
        if response.get("status_code") not in (200, 201):
            error = response.get("error", response.get("detail", "Unknown"))
            if isinstance(error, dict):
                error = str(error)
            raise Exception(f"Failed to update pipeline: {error}")

        # 10. WebSocket notification (non-fatal)
        try:
            pipeline_api_manager.call(
                "notify_pipeline_ws",
                type="update_pipeline",
                pipeline_id=str(pipeline_id),
                data=pipeline_payload,
                connection_key="",
                **creds,
            )
        except Exception as e:
            logger.warning(f"WebSocket notification failed (non-fatal): {e}")

        # 11. Build summary
        changes = []
        if new_nodes:
            changes.append(f"{len(new_nodes)} node(s) added/updated")
        if new_edges:
            changes.append(f"{len(new_edges)} edge(s) added/updated")
        if remove_node_ids:
            changes.append(f"{len(remove_node_ids)} node(s) removed")
        if remove_edge_ids:
            changes.append(f"{len(remove_edge_ids)} edge(s) removed")
        if title is not None:
            changes.append(f"title set to '{title}'")
        if description is not None:
            changes.append("description updated")

        result_message = f"Successfully updated pipeline {pipeline_id}: {', '.join(changes)}"
        logger.info(result_message)
        return result_message

    def _normalize_nodes(self, nodes: list) -> None:
        """Auto-fix common field name issues in nodes (in-place).

        Converts flat position_x/position_y to position: {x, y} format
        that the API expects.
        """
        for node in nodes:
            if "position_x" in node or "position_y" in node:
                node.setdefault("position", {})
                if "position_x" in node:
                    node["position"]["x"] = node.pop("position_x")
                if "position_y" in node:
                    node["position"]["y"] = node.pop("position_y")

    def _normalize_edges(self, edges: list) -> None:
        """Auto-fix common field name issues in edges (in-place).

        Converts from_node_id/to_node_id to source/target format
        that the API expects.
        """
        for edge in edges:
            if "from_node_id" in edge:
                edge["source"] = edge.pop("from_node_id")
            if "to_node_id" in edge:
                edge["target"] = edge.pop("to_node_id")

    def _get_api_credentials(self) -> dict:
        """Return API credentials from the orchestration event."""
        return {
            "access_token": self.orchestration_event.access_token,
            "organization_id": self.orchestration_event.organization.organization_id,
        }

    def _extract_tool_args(self) -> Dict[str, Any]:
        """Extract tool call arguments from orchestration event."""
        extra_params = self.orchestration_event.extra_params or {}
        tool_calls = extra_params.get("tool_calls", [])

        if not tool_calls:
            logger.warning("No tool calls found in orchestration event")
            return {}

        tool_call = tool_calls[0]
        return tool_call.get("args", {})

    def _send_response(self, message: str, is_error: bool = False) -> bool:
        """
        Send the function result back to the orchestrator via Kafka.

        Uses evolve_event API to create proper parent-child event linkage
        for event traceability in the Event Tracking System.

        Args:
            message: Result message to send back
            is_error: Whether this is an error response

        Returns:
            True if event was sent successfully, False otherwise
        """
        try:
            original_extra_params = self.orchestration_event.extra_params or {}
            tool_call_id = None
            tool_name = None
            if ("tool_calls" in original_extra_params and
                original_extra_params["tool_calls"]):
                tool_call = original_extra_params["tool_calls"][0]
                tool_call_id = tool_call.get("id")
                tool_name = tool_call.get("name")

            extra_params = {
                "tool_call_id": tool_call_id,
                "tool_name": tool_name,
                "is_error": is_error
            }

            # ====================================================================
            # CRITICAL: Preserve test execution flags for 'chask function test'
            # ====================================================================
            if original_extra_params.get("is_test"):
                extra_params["is_test"] = True
                if original_extra_params.get("test_execution_uuid"):
                    extra_params["test_execution_uuid"] = original_extra_params["test_execution_uuid"]
            # ====================================================================

            evolve_response = orchestrator_api_manager.call(
                "evolve_event",
                parent_event_uuid=str(self.orchestration_event.event_id),
                event_type="function_call_response",
                source="agent",
                target="orchestrator",
                prompt=message,
                extra_params=extra_params,
                access_token=self.orchestration_event.access_token,
                organization_id=self.orchestration_event.organization.organization_id,
            )

            if evolve_response.get("status_code") not in (200, 201):
                error_msg = evolve_response.get("error", "Unknown error")
                raise Exception(f"Failed to evolve event: {error_msg}")

            evolved_uuid = evolve_response.get("uuid")
            if not evolved_uuid:
                raise Exception("API response missing uuid for evolved event")

            response_event = self.orchestration_event.model_copy(deep=True)
            response_event.event_id = evolved_uuid
            response_event.event_type = "function_call_response"
            response_event.source = "agent"
            response_event.target = "orchestrator"
            response_event.prompt = message
            response_event.extra_params = evolve_response.get("extra_params", extra_params)

            orchestrator_api_manager.call(
                "forward_oe_to_kafka",
                orchestration_event=response_event.model_dump(),
                topic="orchestrator",
                access_token=response_event.access_token,
                organization_id=response_event.organization.organization_id,
            )

            logger.info(
                f"Response sent to orchestrator via Kafka "
                f"[evolved from {self.orchestration_event.event_id} -> {evolved_uuid}]"
            )
            self.response_event_sent = True
            return True

        except Exception as e:
            logger.error(f"Failed to send response to orchestrator: {e}")
            return False

    def _extract_widget_params(self, param_names: list) -> Dict[str, Any]:
        """
        Extract widget parameters supporting both production and test formats.

        Args:
            param_names: List of parameter names to extract

        Returns:
            Dictionary with extracted parameter values
        """
        widget_data = self.orchestration_event.extra_params.get("widget_data", {})

        widgets = widget_data.get("widgets", [])
        widget_values = {w.get("name"): w.get("value") for w in widgets}

        result = {}
        for param_name in param_names:
            result[param_name] = widget_values.get(param_name) or widget_data.get(param_name)

        return result
