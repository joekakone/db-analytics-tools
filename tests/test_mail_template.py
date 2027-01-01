from db_analytics_tools.mail import MAIL_CONTENT, generate_mail


def test_generate_mail_uses_the_given_signature(tmp_path):
    rows = tmp_path / "rows.html"
    rows.write_text("<tr><td>sales.orders</td></tr>", encoding="utf-8")

    content = generate_mail("daily_sales", str(rows), signature="Data Team")

    assert "<strong>daily_sales</strong>" in content
    assert "<tr><td>sales.orders</td></tr>" in content
    assert "Data Team" in content


def test_default_template_has_no_organization_name(tmp_path):
    rows = tmp_path / "rows.html"
    rows.write_text("", encoding="utf-8")

    content = generate_mail("job", str(rows))

    assert "Customer Analytics" not in MAIL_CONTENT
    assert "DB Analytics Tools" in content


def test_generate_mail_escapes_the_job_name(tmp_path):
    rows = tmp_path / "rows.html"
    rows.write_text("", encoding="utf-8")

    content = generate_mail("<b>job</b>", str(rows))

    assert "&lt;b&gt;job&lt;/b&gt;" in content
