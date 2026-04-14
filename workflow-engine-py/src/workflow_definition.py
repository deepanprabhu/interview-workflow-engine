"""
Invoice Export Workflow

Logs into InvoiceHub, scrapes ALL overdue invoices from the list page,
then loops through each invoice to scrape details and check criticality,
sends email if critical, and outputs a CSV of all invoices.

Graph:
  [login] -> [scrape-list] -> [loop-invoices] -> [output-csv]
  
  Loop body (executed for each invoice):
  [scrape-row-detail] -> [check-critical] -> (yes) [send-email] -> loop continues
                                          -> (no)  loop continues
  
  The loop accumulates: detailAmounts, detailCustomerNames, detailContactEmails, notifiedFlags
"""

from src.types import (
    ClickAction,
    ConditionalNode,
    ConditionalNodeData,
    InputAction,
    LoopNode,
    LoopNodeData,
    OpenAction,
    OutputNode,
    OutputNodeData,
    ScrapeAction,
    ScrapeAllAction,
    SendEmailNode,
    SendEmailNodeData,
    WebNode,
    WebNodeData,
    WorkflowDefinition,
    WorkflowEdge,
)

INVOICE_EXPORT_WORKFLOW = WorkflowDefinition(
    variables={
        "invoicehubUrl": "http://localhost:3000",
        "username": "admin",
        "password": "admin123",
    },
    nodes=[
        WebNode(
            id="login",
            data=WebNodeData(actions=[
                OpenAction(id="a1", url="{{invoicehubUrl}}/"),
                InputAction(id="a2", xpath="//input[@name='username']", value="{{username}}"),
                InputAction(id="a3", xpath="//input[@name='password']", value="{{password}}"),
                ClickAction(id="a4", xpath="//button[@type='submit']"),
            ]),
        ),
        WebNode(
            id="scrape-list",
            data=WebNodeData(actions=[
                OpenAction(id="a5", url="{{invoicehubUrl}}/invoices?status=overdue"),
                ScrapeAllAction(id="a6", xpath="//tbody/tr/td[1]", variable="invoiceNumbers"),
            ]),
        ),
        LoopNode(
            id="loop-invoices",
            data=LoopNodeData(
                loop_variable="invoiceNumbers",
                body_node_id="scrape-row-detail",
                accumulate=["detailAmount", "detailCustomer", "detailEmail", "notified"],
            ),
        ),
        WebNode(
            id="scrape-row-detail",
            data=WebNodeData(actions=[
                OpenAction(id="a9", url="{{invoicehubUrl}}/invoices?status=overdue"),
                ScrapeAction(id="a10", xpath="//tbody/tr[{{loopIndex}}]/td[2]", variable="detailAmount"),
                ScrapeAction(id="a11", xpath="//tbody/tr[{{loopIndex}}]/td[4]", variable="daysOverdue"),
                ClickAction(id="a12", xpath="//tbody/tr[{{loopIndex}}]/td[1]/a"),
                ScrapeAction(id="a13", xpath="//div[contains(@class,'customer-name')]", variable="detailCustomer"),
                ScrapeAction(id="a14", xpath="//div[contains(@class,'customer-email')]", variable="detailEmail"),
            ]),
        ),
        ConditionalNode(
            id="check-critical",
            data=ConditionalNodeData(
                prompt="Is this invoice critical enough to escalate? The invoice amount is {{detailAmount}} and it is {{daysOverdue}} days overdue. Consider it critical if the amount exceeds $5,000 or it is more than 60 days overdue.",
                output_variable="notified",
            ),
        ),
        SendEmailNode(
            id="send-email",
            data=SendEmailNodeData(
                to="{{detailEmail}}",
                subject="Overdue Invoice",
                body="Dear {{detailCustomer}}, your invoice for {{detailAmount}} is {{daysOverdue}} days overdue. Please remit payment immediately.",
            ),
        ),
        OutputNode(
            id="output-csv",
            data=OutputNodeData(
                format="csv",
                columns=["Invoice Number", "Amount", "Customer", "Contact Email", "Notified"],
                row_variables=["invoiceNumbers", "detailAmount", "detailCustomer", "detailEmail", "notified"],
                output="output",
            ),
        ),
    ],
    edges=[
        WorkflowEdge(id="e1", source="login", target="scrape-list"),
        WorkflowEdge(id="e2", source="scrape-list", target="loop-invoices"),
        # Loop body edges (internal to loop execution)
        WorkflowEdge(id="e3", source="scrape-row-detail", target="check-critical"),
        WorkflowEdge(id="e4", source="check-critical", target="send-email", branch_handle="yes"),
        # After loop completes, go to output
        WorkflowEdge(id="e5", source="loop-invoices", target="output-csv"),
    ],
)
