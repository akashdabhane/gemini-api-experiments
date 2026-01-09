from flask import Flask, jsonify, request, Response, stream_with_context
import json
import os
from google import genai
from dotenv import load_dotenv
from google.genai import types
from google.genai.types import Part, Content
from flask import jsonify, Response, stream_with_context
import json

import requests
from requests.auth import HTTPBasicAuth
from vertexai.preview.generative_models import GenerativeModel, Part


# Load environment variables from .env
app = Flask(__name__)
# CORS(app)

def stream_gemini_response(prompt, custom_config=None, required_fields=None):
    """
    Stream response chunks from Gemini API with balance management.
    Returns a Flask Response object with Server-Sent Events (SSE).
    
    Args:
        prompt: The prompt to send to Gemini
        custom_config: Optional custom configuration for the model
        required_fields: Dict with member_id, ai_tool_id for balance management
    
    Returns:
        Flask Response object with SSE stream
    """
    print("Stream response chunks from Gemini to client", "*"*100)
    client = genai.Client(api_key=os.getenv("GEMINI_API_KEY"))
    
    
    # ------------------------------------------
    # if(custom_config):
    #     # For patient history not calling V3
    #     if required_fields:
    #         # Get tokens
    #         estimateTokens = checkPromptTokenCount(prompt)
    #         # Get balance
    #         balanceResponse = medisageApiCall(f"/check-ai-coins/{required_fields.get('member_id')}")
    #         if(estimateTokens and balanceResponse) and (float(balanceResponse.get("response").get("balance", 0)) >= estimateTokens):
    #             # Call Gemini
    #             # Use generate_content_stream for streaming +++++++++++++++++++++++++++++++++++++++++++++++++++++++++
    #             response_stream = client.models.generate_content_stream(    # 
    #                 model="gemini-2.0-flash",
    #                 contents=prompt,
    #                 config=custom_config
    #             )
                
    #             # Debit Coins
    #             params = {}
    #             params['member_id'] = required_fields.get('member_id')
    #             params['tokens'] = estimateTokens
    #             params['ai_tool_id'] = required_fields.get('ai_tool_id')
    #             medisageResponse = medisageApiCall(f'/debit-ai-coins', params, 'POST')
                
    #             return Response(streaming_function(response_stream), mimetype="text/event-stream")
    #         else:
    #             return {"status": False , "message": "Insufficient balance"}    
    #     else :
    #         # Call Gemini
    #         # Use generate_content_stream for streaming +++++++++++++++++++++++++++++++++++++++++++++++++++++++++
    #             response_stream = client.models.generate_content_stream(    # 
    #                 model="gemini-2.0-flash",
    #                 contents=prompt,
    #                 config=custom_config
    #             )
    #             return Response(streaming_function(response_stream), mimetype="text/event-stream")

    # else: 
    #     if required_fields:
    #         # Get tokens
    #         estimateTokens = checkPromptTokenCount(prompt)
    #         # Get balance
    #         balanceResponse = medisageApiCall(f"/check-ai-coins/{required_fields.get('member_id')}")
    #         if(estimateTokens and balanceResponse) and (float(balanceResponse.get("response").get("balance", 0)) >= estimateTokens):
    #             # Call Gemini
    #             # Use generate_content_stream for streaming +++++++++++++++++++++++++++++++++++++++++++++++++++++++++
    #             response_stream = client.models.generate_content_stream(    # 
    #                 model="gemini-2.0-flash",
    #                 contents=prompt,
    #                 config={
    #                 "response_mime_type": "application/json",
    #             })
            
                
    #             # Debit Coins
    #             params = {}
    #             params['member_id'] = required_fields.get('member_id')
    #             params['tokens'] = estimateTokens
    #             params['ai_tool_id'] = required_fields.get('ai_tool_id')
    #             medisageResponse = medisageApiCall(f'/debit-ai-coins', params, 'POST')
                
    #             return Response(streaming_function(response_stream), mimetype="text/event-stream")
    #         else:
    #             return {"status": False , "message": "Insufficient balance"}    
    #     else :
    #         # Call Gemini
    #         # Use generate_content_stream for streaming ++++++++++++++++++++++++++++++++++++++++++++++++++++++++
    #         response_stream = client.models.generate_content_stream(
    #             model="gemini-2.0-flash",
    #             contents=prompt,
    #             config=custom_config
    #         )
    #         return Response(streaming_function(response_stream), mimetype="text/event-stream")
    
    # -------------------------------------------
    
    def generate():
        # balance_info = None
        
        try:
            # Check balance and estimate tokens if required_fields provided
            # if required_fields:
            #     print("Checking balance before streaming...", "#"*50)
            #     estimateTokens = checkPromptTokenCount(prompt)
            #     balanceResponse = medisageApiCall(f"/check-ai-coins/{required_fields.get('member_id')}")
                
            #     if not (estimateTokens and balanceResponse):
            #         yield f"data: {json.dumps({'status': False, 'message': 'Failed to check balance'})}\n\n"
            #         return
                
            #     current_balance = float(balanceResponse.get("response", {}).get("balance", 0))
            #     if current_balance < estimateTokens:
            #         yield f"data: {json.dumps({'status': False, 'message': 'Insufficient balance'})}\n\n"
            #         return
                
            #     # Debit coins before streaming
            #     params = {
            #         'member_id': required_fields.get('member_id'),
            #         'tokens': estimateTokens,
            #         'ai_tool_id': required_fields.get('ai_tool_id')
            #     }
            #     medisageResponse = medisageApiCall('/debit-ai-coins', params, 'POST')
            #     balance_info = medisageResponse.get('response', {}).get('balance')
                
            #     # Send balance info first
            #     if balance_info is not None:
            #         yield f"data: {json.dumps({'balance': balance_info})}\n\n"
            
            
            print("Starting Gemini streaming...", "#"*100)
            # Use generate_content_stream for streaming
            response_stream = client.models.generate_content_stream(
                model="gemini-2.0-flash",
                contents=prompt,
                config=custom_config
            )
            
            print("Streaming response initiated...", "%"*100)
            # Iterate over response chunks
            for chunk in response_stream:
                if hasattr(chunk, 'text') and chunk.text:
                    print("[STREAM CHUNK]", chunk.text[:50], "...", flush=True)
                    # Send each chunk as SSE
                    yield f"data: {json.dumps({'text': chunk.text})}\n\n"
            
            # Send completion signal
            yield f"data: [DONE]\n\n"
            print("Streaming completed successfully", "="*100)
                    
        except Exception as e:
            print("Error during streaming:", str(e), "!"*100)
            yield f"data: {json.dumps({'status': False, 'message': str(e)})}\n\n"
    
    # Return as SSE stream
    return Response(stream_with_context(generate()), mimetype="text/event-stream")

    # , headers={
    #     "Cache-Control": "no-cache",
    #     'X-Accel-Buffering': 'no'  # Disable buffering for nginx
    # }

@app.route("/")
def home():
    return "Hello Flask"

@app.route("/stream-data", methods=["POST"])
def stream():
    """
    Streaming endpoint that returns real-time Gemini API responses.
    Uses Server-Sent Events (SSE) to stream data as it's generated.
    """
    data = request.get_json()

    patient_type = data.get("patient_type")
    patient_condition = data.get("patient_condition")
    medicine_name = data.get("medicine_name")
    ai_tool_id = data.get("ai_tool_id")
    member_id = data.get("member_id")

    # Validate required fields
    required_fields = {
        "patient_type": patient_type,
        "patient_condition": patient_condition,
        "medicine_name": medicine_name,
        "ai_tool_id": ai_tool_id,
        "member_id": member_id,
    }

    missing_fields = [
        {"field": k, "error": f"{k.capitalize()} is required."}
        for k, v in required_fields.items()
        if not v or not isinstance(v, str)
    ]

    if missing_fields:
        return (
            jsonify(
                {
                    "status": False,
                    "error_code": "MISSING_REQUIRED_FIELDS",
                    "errors": missing_fields,
                }
            ),
            400,
        )

    # Define response schema
    core_response_schema = {
        "type": "OBJECT",
        "properties": {
            "is_medicine_valid": {"type": "BOOLEAN"},
            "medicine_name": {"type": "STRING"},
            "patient_type": {"type": "STRING"},
            "patient_condition": {"type": "STRING"},
            "dosage_info": {"type": "STRING"},
            "precautionary_measures": {"type": "STRING"},
            "error_message": {"type": "STRING"},
        },
        "required": [
            "is_medicine_valid",
            "medicine_name",
            "patient_type",
            "patient_condition",
            "dosage_info",
            "precautionary_measures",
            "error_message",
        ],
    }

    custom_gen_config = {
        "response_mime_type": "application/json",
        "response_schema": core_response_schema,
    }

    prompt = f"""
        You are a highly knowledgeable and certified pharmacist/druggist. Your primary goal is to provide accurate and safe drug dosage information and precautionary measures for medical professionals.

        Based on the provided 'patient_type', 'patient_condition', and 'medicine_name', perform the following steps:

        1.  **Medicine Validation**: First, strictly validate if '{medicine_name}' is a recognized and valid medicine name.
            * If '{medicine_name}' is NOT a valid medicine, set 'is_medicine_valid' to \`false\`, provide an 'error_message' explaining it's not a recognized medicine, and leave 'dosage_info' and 'precautionary_measures' empty strings.
            * If '{medicine_name}' IS a valid medicine, set 'is_medicine_valid' to \`true\`.

        2.  **Dosage Information (if valid medicine)**: Provide concise and precise dosage information for '{medicine_name}' tailored specifically for a '{patient_type}' patient with a '{patient_condition}'. This should include typical administration routes and frequencies. Focus on key dosage aspects without being excessively verbose. Ensure the information is relevant to the given patient type and condition. Avoid responding with "N/A" or "not applicable". If information is not available, provide an empty string for this field.

        3.  **Precautionary Measures (if valid medicine)**: Detail crucial precautionary measures and important considerations when administering '{medicine_name}' to a '{patient_condition}' patient with a '{patient_type}'. This should cover potential side effects, contraindications, important monitoring, and specific advice relevant to the patient's profile. Avoid responding with "N/A" or "not applicable". If information is not available, provide an empty string for this field.

        4.  **Response Format**: Ensure your response strictly adheres to the JSON schema provided. Do not include any additional text outside the JSON object.

        Here are the details:
        Patient Type: {patient_type}
        Patient Condition: {patient_condition}
        Medicine Name: {medicine_name}
        """

    # Return the streaming response from geminiHelper
    return stream_gemini_response(
        prompt, custom_config=custom_gen_config, required_fields=required_fields
    )


if __name__ == "__main__":
    app.run(debug=True)
