"""The policy corpus stage 2 retrieves from (MongoDB fema.policy_sections).

LAB CORPUS. These sections paraphrase concepts from FEMA's Individual
Assistance Program and Policy Guide (IAPPG) to cover the reference design's nine review
criteria. Section ids are lab-assigned and the wording is ours: do not cite
them as FEMA text. For a real deployment, load the actual IAPPG.

Each section: id, title, criterion (one of the reference design's nine), text.
"""

POLICY_SECTIONS = [
    # 1. claim ceiling
    {"section_id": "IAPPG-LAB 2.1", "title": "Maximum award (financial assistance ceiling)",
     "criterion": "claim_ceiling",
     "text": "Financial assistance to an individual or household is capped by an annual maximum award. "
             "For this disaster the lab ceiling is $42,500 per award. A claim that is otherwise eligible "
             "but exceeds the ceiling is approved only up to the ceiling; the excess is not payable. "
             "Reviewers should approve the eligible portion rather than deny the claim."},
    {"section_id": "IAPPG-LAB 2.2", "title": "Partial approval",
     "criterion": "claim_ceiling",
     "text": "When part of a claim is eligible and part is not -- because of the award ceiling, ineligible "
             "items, or a partial insurance settlement -- the eligible portion is approved and the "
             "ineligible portion is itemised with the reason. Partial approval is preferred over denial."},
    # 2. duplication of benefits
    {"section_id": "IAPPG-LAB 3.1", "title": "Duplication of benefits",
     "criterion": "duplication_of_benefits",
     "text": "Assistance may not duplicate benefits received from another source for the same loss, "
             "including insurance settlements. If an insurance payout already covers the full claimed "
             "loss, the claim is ineligible. If insurance covers part of the loss, only the uncovered "
             "portion may be approved."},
    {"section_id": "IAPPG-LAB 3.2", "title": "Insurance settlement required first",
     "criterion": "duplication_of_benefits",
     "text": "Applicants with insurance must file with their insurer. Assistance addresses unmet needs "
             "after insurance. The insurance payout amount must be subtracted from the eligible loss."},
    # 3. primary residence
    {"section_id": "IAPPG-LAB 4.1", "title": "Primary residence requirement",
     "criterion": "primary_residence",
     "text": "Housing assistance is available only for an applicant's primary residence -- the dwelling "
             "where the applicant lives more than six months of the year. Damage to a secondary or "
             "vacation home is not eligible for housing assistance."},
    {"section_id": "IAPPG-LAB 4.2", "title": "Verifying occupancy",
     "criterion": "primary_residence",
     "text": "Occupancy is verified through documents such as a driver's license, utility bills, or a "
             "lease showing the damaged address as the applicant's residence at the time of the disaster."},
    # 4. assessment source
    {"section_id": "IAPPG-LAB 5.1", "title": "Damage assessment and inspection",
     "criterion": "assessment_source",
     "text": "Eligible real-property damage is determined by a FEMA inspection. Contractor estimates and "
             "applicant self-reports are not sufficient on their own to determine the award; when no FEMA "
             "inspection is on file the applicant must be asked for documentation or an inspection must "
             "be scheduled before any payment."},
    {"section_id": "IAPPG-LAB 5.2", "title": "Requesting additional documentation",
     "criterion": "assessment_source",
     "text": "When the record is incomplete -- no inspection, unverifiable estimates, or missing proof of "
             "ownership or occupancy -- the reviewer requests documentation instead of approving or denying."},
    # 5. property use
    {"section_id": "IAPPG-LAB 6.1", "title": "Business and rental property",
     "criterion": "property_use",
     "text": "Individual assistance does not cover business property or residential property the "
             "applicant rents out to others. Owners of rental property should be referred to the SBA "
             "disaster loan program. Renters may receive assistance for their own personal property and "
             "rental assistance."},
    # 6. ineligible items
    {"section_id": "IAPPG-LAB 7.1", "title": "Ineligible items",
     "criterion": "ineligible_items",
     "text": "Personal property assistance covers essential items only: furniture, appliances, clothing, "
             "and items needed for daily living or work. Recreational vehicles, boats, jet skis, luxury "
             "goods, artwork, and second vehicles are not eligible. Ineligible items are removed from the "
             "claim and the essential items approved."},
    # 7. pre-existing damage
    {"section_id": "IAPPG-LAB 8.1", "title": "Disaster-caused damage only",
     "criterion": "pre_existing_damage",
     "text": "Only damage caused by the declared disaster is eligible. Damage that existed before the "
             "incident period -- deferred maintenance, earlier storms, or prior wear -- is ineligible, "
             "even if the disaster made it worse."},
    # 8. explicit duplication
    {"section_id": "IAPPG-LAB 9.1", "title": "Duplicate applications",
     "criterion": "explicit_duplication",
     "text": "One application per household per disaster. A second claim for the same loss by the same "
             "applicant or household -- including resubmissions under a new claim number -- is a duplicate "
             "and must be denied. Knowingly submitting a duplicate claim is treated as fraud."},
    # 9. shared credentials
    {"section_id": "IAPPG-LAB 10.1", "title": "Identity and payment verification",
     "criterion": "shared_credentials",
     "text": "Each applicant's identity and payment account must be unique. Multiple unrelated applicants "
             "directing payments to the same bank account, or sharing contact credentials, is a strong "
             "indicator of an organised fraud ring. Such claims are denied as fraudulent and referred to "
             "the Office of Inspector General."},
    {"section_id": "IAPPG-LAB 10.2", "title": "Fraud referral",
     "criterion": "shared_credentials",
     "text": "Claims showing deliberate misrepresentation -- shared payment accounts across applicants, "
             "fabricated damage, or duplicate submissions -- are denied as fraud. The denial must state "
             "the specific evidence."},
    # general
    {"section_id": "IAPPG-LAB 1.1", "title": "Eligible claims",
     "criterion": "general",
     "text": "A claim is approved in full when the damage was caused by the declared disaster to the "
             "applicant's primary residence or essential property, it is verified by a FEMA inspection, "
             "it is not covered by insurance or another source, and it is within the award ceiling."},
]
